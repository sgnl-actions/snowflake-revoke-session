import {
  getAuthorizationHeader,
  getBaseURL,
  SGNL_USER_AGENT
} from '@sgnl-actions/utils';

class RetryableError extends Error {
  constructor(message) {
    super(message);
    this.retryable = true;
  }
}

class FatalError extends Error {
  constructor(message) {
    super(message);
    this.retryable = false;
  }
}

function validateInputs(params) {
  if (
    !params.username ||
    typeof params.username !== 'string' ||
    params.username.trim() === ''
  ) {
    throw new FatalError('Invalid or missing username parameter');
  }
}

// Snowflake unquoted identifier rules:
// https://docs.snowflake.com/en/sql-reference/identifiers-syntax
const UNQUOTED_IDENTIFIER = /^[A-Za-z_][A-Za-z0-9_$]*$/;

// eslint-disable-next-line no-control-regex
const CONTROL_CHARACTERS = /[\u0000-\u001f\u007f]/;

/**
 * Convert a username into a safe, double-quoted Snowflake identifier.
 *
 * A value wrapped in double quotes is treated as a quoted (case-sensitive)
 * identifier: the outer quotes are removed and every embedded double quote is
 * doubled. Any other value must be a valid unquoted identifier, and is
 * uppercased to match how Snowflake resolves unquoted identifiers.
 *
 * @param {string} username - Username as provided in params
 * @returns {string} Quoted identifier that is safe to place in SQL text
 */
function quoteIdentifier(username) {
  const value = username.trim();

  if (value.length >= 2 && value.startsWith('"') && value.endsWith('"')) {
    const name = value.slice(1, -1);

    if (name === '' || CONTROL_CHARACTERS.test(name)) {
      throw new FatalError('Invalid username: quoted identifier is empty or contains control characters');
    }

    return `"${name.replace(/"/g, '""')}"`;
  }

  if (!UNQUOTED_IDENTIFIER.test(value)) {
    throw new FatalError(
      'Invalid username: must be a valid unquoted Snowflake identifier, or wrapped in double quotes'
    );
  }

  return `"${value.toUpperCase()}"`;
}

function parseDuration(durationStr) {
  if (!durationStr) return 100; // default 100ms

  const match = durationStr.match(/^(\d+(?:\.\d+)?)(ms|s|m|h)?$/i);
  if (!match) {
    console.warn(
      `Invalid duration format: ${durationStr}, using default 100ms`
    );

    return 100;
  }

  const value = parseFloat(match[1]);
  const unit = (match[2] || 'ms').toLowerCase();

  switch (unit) {
  case 'ms':
    return value;
  case 's':
    return value * 1000;
  case 'm':
    return value * 60 * 1000;
  case 'h':
    return value * 60 * 60 * 1000;
  default:
    return value;
  }
}

async function executeStatement(statement, authHeader, baseUrl, tokenType) {
  const url = `${baseUrl}/api/v2/statements`;

  const headers = {
    Authorization: authHeader,
    'Content-Type': 'application/json',
    Accept: '*/*',
    'User-Agent': SGNL_USER_AGENT
  };

  // Add token type header if specified. Omitted for AUTO, letting Snowflake
  // detect the token type itself.
  if (tokenType) {
    headers['X-Snowflake-Authorization-Token-Type'] = tokenType;
  }

  const response = await fetch(url, {
    method: 'POST',
    headers,
    body: JSON.stringify({ statement })
  });

  if (!response.ok) {
    const responseText = await response.text();

    if (response.status === 429) {
      throw new RetryableError('Snowflake API rate limit exceeded');
    }

    if (response.status === 401) {
      throw new FatalError('Invalid or expired authentication token');
    }

    if (response.status === 403) {
      throw new FatalError('Insufficient permissions to execute statement');
    }

    if (response.status === 422) {
      // Unprocessable Entity - likely invalid SQL statement
      throw new FatalError(`Invalid SQL statement: ${responseText}`);
    }

    if (response.status >= 500) {
      throw new RetryableError(
        `Snowflake API server error: ${response.status}`
      );
    }

    throw new FatalError(
      `Failed to execute statement: ${response.status} ${response.statusText} - ${responseText}`
    );
  }

  const data = await response.json();
  return data;
}

// Valid token type values from Snowflake SQL API auth docs:
// https://docs.snowflake.com/en/developer-guide/sql-api/authenticating
const VALID_TOKEN_TYPES = new Set([
  'KEYPAIR_JWT',
  'OAUTH',
  'PROGRAMMATIC_ACCESS_TOKEN',
  'WORKLOAD_IDENTITY_FEDERATION'
]);

/**
 * Determine the X-Snowflake-Authorization-Token-Type header value based on
 * the configured auth method in context. Returns null when the header should
 * be omitted (AUTO mode) — Snowflake will auto-detect in that case.
 *
 * An explicit params.snowflake_auth_token_type input overrides the
 * auto-selected value. Set it to "AUTO" to omit the header entirely.
 *
 * @param {Object} params - Job input parameters
 * @param {Object} context - Execution context
 * @returns {string|null} Token type value, or null to omit the header
 */
function getTokenType(params, context) {
  const secrets = context.secrets || {};

  const override = params.snowflake_auth_token_type;
  if (override !== undefined && override !== null && override !== '') {
    if (override === 'AUTO') {
      return null;
    }

    if (!VALID_TOKEN_TYPES.has(override)) {
      throw new FatalError(
        `Invalid snowflake_auth_token_type "${override}". Valid values: ${[...VALID_TOKEN_TYPES].join(', ')}, AUTO`
      );
    }

    return override;
  }

  // Key off auth method type, not token content. OAuth tokens are often JWTs and would be
  // misdetected by content-inspection.
  if (secrets.BEARER_AUTH_TOKEN) {
    return 'KEYPAIR_JWT';
  }

  if (
    secrets.OAUTH2_CLIENT_CREDENTIALS_CLIENT_SECRET ||
    secrets.OAUTH2_AUTHORIZATION_CODE_ACCESS_TOKEN
  ) {
    return 'OAUTH';
  }

  return null;
}

export default {
  /**
   * Main execution handler - revokes all active sessions for a Snowflake user
   * @param {Object} params - Job input parameters
   * @param {string} params.username - The Snowflake username to revoke sessions for (required)
   * @param {string} [params.delay] - Optional delay between disable and re-enable operations (e.g., 100ms, 1s)
   * @param {string} [params.address] - Optional Snowflake API base URL
   * @param {string} [params.snowflake_auth_token_type] - Optional override for X-Snowflake-Authorization-Token-Type header
   *
   * @param {Object} context - Execution context with secrets and environment
   * @param {string} context.environment.ADDRESS - Snowflake API base URL
   *
   * The configured auth type will determine which of the following secrets are available:
   * @param {string} context.secrets.BEARER_AUTH_TOKEN
   *
   * @param {string} context.secrets.OAUTH2_CLIENT_CREDENTIALS_CLIENT_SECRET
   * @param {string} context.environment.OAUTH2_CLIENT_CREDENTIALS_AUDIENCE
   * @param {string} context.environment.OAUTH2_CLIENT_CREDENTIALS_AUTH_STYLE
   * @param {string} context.environment.OAUTH2_CLIENT_CREDENTIALS_CLIENT_ID
   * @param {string} context.environment.OAUTH2_CLIENT_CREDENTIALS_SCOPE
   * @param {string} context.environment.OAUTH2_CLIENT_CREDENTIALS_TOKEN_URL
   *
   * @param {string} context.secrets.OAUTH2_AUTHORIZATION_CODE_ACCESS_TOKEN
   *
   * @returns {Promise<Object>} Action result
   */
  invoke: async (params, context) => {
    console.log('Starting Snowflake Revoke Session action');

    try {
      validateInputs(params);

      const { username, delay } = params;

      console.log(`Processing username: ${username}`);

      // Validate and quote before any request so a malformed username never
      // reaches Snowflake as SQL text.
      const identifier = quoteIdentifier(username);

      // Get authorization header and token type before making any requests so
      // Basic auth and invalid overrides fail fast before hitting the network.
      const tokenType = getTokenType(params, context);
      const authHeader = await getAuthorizationHeader(context);

      // Get base URL
      const baseUrl = getBaseURL(params, context);

      // Parse delay duration
      const delayMs = parseDuration(delay);

      // Step 1: Disable the user (this revokes all sessions)
      console.log(`Disabling user: ${username}`);
      const disableStatement = `ALTER USER ${identifier} SET DISABLED = TRUE`;
      const disableResult = await executeStatement(
        disableStatement,
        authHeader,
        baseUrl,
        tokenType
      );

      // Add delay between operations
      console.log(`Waiting ${delayMs}ms before re-enabling user`);
      await new Promise((resolve) => setTimeout(resolve, delayMs));

      // Step 2: Re-enable the user
      console.log(`Re-enabling user: ${username}`);
      const enableStatement = `ALTER USER ${identifier} SET DISABLED = FALSE`;
      const enableResult = await executeStatement(
        enableStatement,
        authHeader,
        baseUrl,
        tokenType
      );

      const result = {
        username,
        sessionsRevoked: true,
        userDisabled: disableResult.statementHandle || true,
        userReEnabled: enableResult.statementHandle || true,
        revokedAt: new Date().toISOString()
      };

      console.log(`Successfully revoked sessions for user: ${username}`);
      return result;
    } catch (error) {
      console.error(`Error revoking Snowflake sessions: ${error.message}`);

      if (error instanceof RetryableError || error instanceof FatalError) {
        throw error;
      }

      throw new FatalError(`Unexpected error: ${error.message}`);
    }
  },

  /**
   * Error recovery handler - handles errors during session revocation
   *
   * @param {Object} params - Original params plus error information
   * @param {Object} context - Execution context
   *
   * @returns {Object} Recovery results
   */
  error: async (params, _context) => {
    const { error } = params;
    console.error(`Error handler invoked: ${error?.message}`);

    // Re-throw to let framework handle retries
    throw error;
  },

  /**
   * Halt handler - handles graceful shutdown
   *
   * @param {Object} params - Halt parameters including reason
   * @param {Object} context - Execution context
   *
   * @returns {Object} Halt results
   */
  halt: async (params, _context) => {
    const { reason, username } = params;
    console.log(`Job is being halted (${reason})`);

    return {
      username: username || 'unknown',
      reason: reason || 'unknown',
      haltedAt: new Date().toISOString(),
      cleanupCompleted: true
    };
  }
};
