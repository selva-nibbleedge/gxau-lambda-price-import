const { Pool } = require("pg");
// PostgreSQL connection pool for database operations
let pool;

/**
 * Creates and returns a PostgreSQL connection pool
 * Uses environment variables for database configuration
 */
const getDbPool = () => {
  if (!pool) {
    pool = new Pool({
      host: process.env.DB_HOST,
      port: process.env.DB_PORT,
      database: process.env.DB_NAME,
      user: process.env.DB_USERNAME,
      password: process.env.DB_PASSWORD,
      ssl:
        process.env.DB_SSL === "true" ? { rejectUnauthorized: false } : false,
      max: 20, // Maximum number of connections in pool
      idleTimeoutMillis: 30000, // Close idle connections after 30 seconds
      connectionTimeoutMillis: 2000, // Timeout for new connections
    });
  }
  return pool;
};

const createDbConnection = (client) => {
  return {
    client: client, // Direct database client access

    /**
     * Database connection wrapper for raw SQL queries
     * Used for complex operations like bulk PCF upserts
     */
    async query(query, params = []) {
      try {
        return await client.query(query, params);
      } catch (error) {
        console.error("Error executing raw query:", error);
        throw error;
      }
    },
  };
};

exports.handler = async (event) => {
  const pool = await getDbPool();
  let client;
  let transaction;

  try {
    client = await pool.connect();
    await client.query("SELECT 1");
    console.log("Database connection successful");
    const db = createDbConnection(client);

    await db.query(`BEGIN`);
    transaction = true;

    await db.query(
      `DELETE FROM product_pcfs WHERE id IN (
            WITH product_max_dates AS (
                SELECT 
                    lnk.product_id,
                    MAX(pcfs.date) AS max_date
                FROM product_pcfs pcfs
                INNER JOIN product_pcfs_product_lnk lnk ON pcfs.id = lnk.product_pcf_id
                GROUP BY lnk.product_id
            )
            SELECT pcfs.id
            FROM product_pcfs pcfs
            INNER JOIN product_pcfs_product_lnk lnk ON pcfs.id = lnk.product_pcf_id
            INNER JOIN product_max_dates pmd ON lnk.product_id = pmd.product_id
            WHERE pcfs.date < pmd.max_date - INTERVAL '5 days'
        )`
    );

    await db.query(`COMMIT`);
    transaction = false;

    return {
      statusCode: 200,
      body: JSON.stringify({
        message: "PCF data cleaned successfully",
      }),
    };
  } catch (error) {
    console.error("Error:", error);
    if (transaction) {
      try {
        await db.query(`ROLLBACK`);
      } catch (rollbackError) {
        console.error("Error rolling back transaction:", rollbackError);
      }
    }

    return {
      statusCode: 500,
      body: JSON.stringify({ error: error.message }),
    };
  } finally {
    if (client) {
      try {
        client.release();
        console.log("Database connection released");
      } catch (releaseError) {
        console.error("Error releasing connection:", releaseError);
      }
    }
  }
};
