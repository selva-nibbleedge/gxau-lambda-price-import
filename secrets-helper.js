/**
 * AWS Systems Manager Parameter Store Helper
 *
 * Provides secure parameter retrieval with caching to minimize API calls
 * and improve Lambda performance.
 *
 * Benefits:
 * - Centralized secret management
 * - Automatic encryption at rest
 * - Reduced API calls through caching
 * - No additional Lambda layers required
 */

const AWS = require('aws-sdk');
const ssm = new AWS.SSM();

// In-memory cache for parameter values
// Persists across invocations in the same Lambda container
const cache = {
  params: {},
  timestamp: {}
};

const CACHE_TTL = 5 * 60 * 1000; // 5 minutes

/**
 * Retrieves a parameter from AWS Systems Manager Parameter Store
 * Implements caching to reduce API calls and improve performance
 *
 * @param {string} name - Parameter name (e.g., '/gxau/lambda/DB_HOST')
 * @returns {Promise<string>} - Parameter value
 */
async function getParameter(name) {
  const now = Date.now();

  // Return cached value if still valid
  if (cache.params[name] && (now - cache.timestamp[name]) < CACHE_TTL) {
    return cache.params[name];
  }

  try {
    const result = await ssm.getParameter({
      Name: name,
      WithDecryption: true // Decrypt SecureString parameters
    }).promise();

    cache.params[name] = result.Parameter.Value;
    cache.timestamp[name] = now;

    return result.Parameter.Value;
  } catch (error) {
    console.error(`Error fetching parameter ${name}:`, error);
    throw new Error(`Failed to retrieve parameter: ${name}`);
  }
}

/**
 * Retrieves multiple parameters in a single API call
 * More efficient than individual getParameter calls
 *
 * @param {string[]} names - Array of parameter names
 * @returns {Promise<Object>} - Object mapping parameter names to values
 */
async function getParameters(names) {
  const now = Date.now();
  const uncachedNames = [];
  const result = {};

  // Check cache first
  for (const name of names) {
    if (cache.params[name] && (now - cache.timestamp[name]) < CACHE_TTL) {
      result[name] = cache.params[name];
    } else {
      uncachedNames.push(name);
    }
  }

  // Fetch uncached parameters in batches (SSM limit is 10 per request)
  if (uncachedNames.length > 0) {
    const batchSize = 10;
    const allInvalidParameters = [];

    try {
      // Split into batches of 10
      for (let i = 0; i < uncachedNames.length; i += batchSize) {
        const batch = uncachedNames.slice(i, i + batchSize);

        const response = await ssm.getParameters({
          Names: batch,
          WithDecryption: true
        }).promise();

        response.Parameters.forEach(param => {
          cache.params[param.Name] = param.Value;
          cache.timestamp[param.Name] = now;
          result[param.Name] = param.Value;
        });

        // Collect invalid parameters from all batches
        if (response.InvalidParameters && response.InvalidParameters.length > 0) {
          allInvalidParameters.push(...response.InvalidParameters);
        }
      }

      // Report any parameters that weren't found
      if (allInvalidParameters.length > 0) {
        console.error('Invalid parameters:', allInvalidParameters);
        throw new Error(`Parameters not found: ${allInvalidParameters.join(', ')}`);
      }
    } catch (error) {
      console.error('Error fetching parameters:', error);
      throw error;
    }
  }

  return result;
}

/**
 * Loads all application secrets on Lambda cold start
 * Call this once at module initialization for best performance
 *
 * Uses ENVIRONMENT env var to determine which parameter path to use:
 * - ENVIRONMENT=uat → /gxau/lambda/uat/DB_HOST
 * - ENVIRONMENT=prod → /gxau/lambda/prod/DB_HOST
 *
 * @returns {Promise<Object>} - Configuration object with all secrets
 */
async function loadSecrets() {
  // Get environment from single env var (defaults to 'uat')
  const environment = process.env.ENVIRONMENT || 'uat';
  console.log(`Loading secrets for environment: ${environment}`);

  // Build parameter paths with environment prefix
  const basePath = `/gxau/lambda/${environment}`;
  const parameterNames = [
    `${basePath}/DB_HOST`,
    `${basePath}/DB_PORT`,
    `${basePath}/DB_NAME`,
    `${basePath}/DB_USERNAME`,
    `${basePath}/DB_PASSWORD`,
    `${basePath}/DB_SSL`,
    `${basePath}/AWS_PRICEDATA_REGION`,
    `${basePath}/AWS_PRICEDATA_ACCESS_KEY_ID`,
    `${basePath}/AWS_PRICEDATA_SECRET_ACCESS_KEY`,
    `${basePath}/AWS_S3_ACCESS_KEY_ID`,
    `${basePath}/AWS_S3_ACCESS_SECRET`,
    `${basePath}/AWS_BUCKET`,
    `${basePath}/AWS_S3_BASE_URL`
  ];

  const params = await getParameters(parameterNames);

  // Structure the configuration for easy access
  return {
    db: {
      host: params[`${basePath}/DB_HOST`],
      port: params[`${basePath}/DB_PORT`],
      database: params[`${basePath}/DB_NAME`],
      username: params[`${basePath}/DB_USERNAME`],
      password: params[`${basePath}/DB_PASSWORD`],
      ssl: params[`${basePath}/DB_SSL`]
    },
    aws: {
      priceData: {
        region: params[`${basePath}/AWS_PRICEDATA_REGION`],
        accessKeyId: params[`${basePath}/AWS_PRICEDATA_ACCESS_KEY_ID`],
        secretAccessKey: params[`${basePath}/AWS_PRICEDATA_SECRET_ACCESS_KEY`]
      },
      s3: {
        accessKeyId: params[`${basePath}/AWS_S3_ACCESS_KEY_ID`],
        secretAccessKey: params[`${basePath}/AWS_S3_ACCESS_SECRET`],
        bucket: params[`${basePath}/AWS_BUCKET`],
        baseUrl: params[`${basePath}/AWS_S3_BASE_URL`]
      }
    }
  };
}

/**
 * Clears the parameter cache
 * Useful for testing or forcing a refresh
 */
function clearCache() {
  cache.params = {};
  cache.timestamp = {};
}

module.exports = {
  getParameter,
  getParameters,
  loadSecrets,
  clearCache
};
