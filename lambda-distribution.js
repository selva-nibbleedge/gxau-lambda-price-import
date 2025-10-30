const {
  getDbPool,
  createDbConnection,
  readFilesFromS3,
  parseAsDate,
  safeParseFloat,
  chunkArray,
} = require("./shared");

// S3 folder path for distribution data
const DISTRIBUTION_FOLDER_PATH = "gxaustralia/inbound/distribution/";

/**
 * Processes distribution data and updates product distribution records
 * Handles distribution announcements, ex-dates, and payment information
 * Uses linking tables for product relationships
 *
 * @param {Array} records - Records from CSV
 * @param {Object} doc - Daily import document record
 * @param {Object} db - Database connection
 */
const processDistribution = async (records, doc, db) => {
  let transaction;
  try {
    await db.query("BEGIN");
    transaction = true;

    const distributionRecords = [];
    distributionRecords.push(
      ...records
        .filter((record) => record.fundid && record.exdate)
        .map((record) => {
          const exDate = parseAsDate(record.exdate);
          if (!exDate || isNaN(exDate)) {
            console.warn(`Invalid date for record: ${JSON.stringify(record)}`);
            return null;
          }

          return {
            announce_date: parseAsDate(record.announcedate),
            ex_date: exDate,
            record_date: parseAsDate(record.recorddate),
            pay_date: parseAsDate(record.paydate),
            net_amount: safeParseFloat(record.netamount),
            franking_level: safeParseFloat(record.frankinglevel),
            type: record.type,
            ticker: record.fundid.trim().toUpperCase(),
          };
        })
    );

    const uniqueTickers = [
      ...new Set(distributionRecords.map((r) => r.ticker)),
    ];
    const existingProducts = await db.query(
      `SELECT id, ticker FROM products WHERE UPPER(ticker) = ANY($1)`,
      [uniqueTickers]
    );

    const validTickers = new Set(
      existingProducts.rows.map((p) => p.ticker.toUpperCase())
    );
    const validRecords = distributionRecords.filter((r) =>
      validTickers.has(r.ticker)
    );

    if (validRecords.length > 0) {
      // Bulk upsert query with linking tables
      const query = `
        WITH existing_distributions AS (
          SELECT pd.id, pd.ex_date, p.ticker
          FROM product_distributions pd
          JOIN product_distributions_product_lnk pdpl ON pd.id = pdpl.product_distribution_id
          JOIN products p ON pdpl.product_id = p.id
        ),
        distribution_input AS (
          SELECT *
          FROM jsonb_to_recordset($1::jsonb) AS x(
            announce_date timestamp,
            ex_date timestamp,
            record_date timestamp,
            pay_date timestamp,
            net_amount float,
            franking_level float,
            type text,
            ticker text
          )
        ),
        inserted_distributions AS (
          INSERT INTO product_distributions (
            document_id, announce_date, ex_date, record_date, pay_date, 
            net_amount, franking_level, type, notes, created_at, updated_at, published_at
          )
          SELECT 
            gen_random_uuid(), x.announce_date, x.ex_date, x.record_date, x.pay_date,
            x.net_amount, x.franking_level, x.type, x.ticker, NOW(), NOW(), NOW()
          FROM distribution_input x
          LEFT JOIN existing_distributions ed
            ON ed.ex_date = x.ex_date AND ed.ticker = x.ticker
          WHERE ed.id IS NULL
          RETURNING id, notes
        ),
        updated_distributions AS (
          UPDATE product_distributions pd
          SET
            announce_date = x.announce_date,
            record_date = x.record_date,
            pay_date = x.pay_date,
            net_amount = x.net_amount,
            franking_level = x.franking_level,
            type = x.type,
            notes = x.ticker,
            updated_at = NOW()
          FROM distribution_input x
          WHERE pd.id IN (
            SELECT ed.id FROM existing_distributions ed 
            WHERE ed.ex_date = x.ex_date AND ed.ticker = x.ticker
          )
          RETURNING pd.id, pd.notes
        )
        INSERT INTO product_distributions_product_lnk (product_distribution_id, product_id)
        SELECT combined_distributions.id, p.id
        FROM (
          SELECT id, inserted_distributions.notes FROM inserted_distributions
          UNION
          SELECT id, updated_distributions.notes FROM updated_distributions
        ) combined_distributions
        JOIN products p ON p.ticker = combined_distributions.notes
        ON CONFLICT (product_distribution_id, product_id) DO NOTHING
      `;

      if (validRecords.length > 500) {
        const chunks = chunkArray(validRecords, 500);
        for (const chunk of chunks) {
          await db.query(query, [JSON.stringify(chunk)]);
        }
      } else {
        await db.query(query, [JSON.stringify(validRecords)]);
      }
      console.log(
        `Bulk upsert of ${validRecords.length} distribution records completed`
      );

      await db.query("COMMIT");
      transaction = false;

      await db.query(
        `UPDATE daily_imports SET processed = true, notes = $1, updated_at = $2 WHERE document_id = $3`,
        [
          `Processed ${validRecords.length} valid distribution records out of ${distributionRecords.length}`,
          new Date(),
          doc.document_id,
        ]
      );
    } else {
      await db.query("COMMIT");
      transaction = false;
      await db.query(
        `UPDATE daily_imports SET processed = true, notes = $1, updated_at = $2 WHERE document_id = $3`,
        ["No valid records to process", new Date(), doc.document_id]
      );
    }
  } catch (e) {
    console.error("Error in processDistribution:", e);

    // Rollback transaction if it exists
    if (transaction) {
      try {
        await db.query("ROLLBACK");
      } catch (rollbackError) {
        console.error("Error rolling back transaction:", rollbackError);
      }
    }

    await db.query(
      `UPDATE daily_imports SET processed = false, notes = $1, updated_at = $2 WHERE document_id = $3`,
      [e.toString().substring(0, 1000), new Date(), doc.document_id] // Limit error message length
    );

    throw e; // Re-throw to ensure Lambda reports failure
  }
};

/**
 * Distribution Lambda handler function
 * Establishes database connection and processes distribution data
 */
exports.handler = async (event) => {
  const pool = await getDbPool();
  let client;

  try {
    client = await pool.connect();
    await client.query("SELECT 1");
    console.log("Database connection successful");
    const db = createDbConnection(client);
    await readFilesFromS3(
      DISTRIBUTION_FOLDER_PATH,
      db,
      processDistribution,
      event.syncId,
      event.isLast
    );

    return {
      statusCode: 200,
      body: JSON.stringify({
        message: "Distribution data import completed successfully",
      }),
    };
  } catch (error) {
    console.error("Error:", error);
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
