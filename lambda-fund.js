const {
  getDbPool,
  createDbConnection,
  readFilesFromS3,
  parseAsDate,
  safeParseFloat,
  safeParseInt,
  chunkArray,
} = require("./shared");

// S3 folder path for fund data
const FUND_FOLDER_PATH = "gxaustralia/inbound/fund/";

/**
 * Processes daily fund timeseries data (NAV, AUM, units)
 * Updates product daily timeseries records with linking tables
 *
 * @param {Array} records - Records from CSV
 * @param {Object} doc - Daily import document record
 * @param {Object} db - Database connection
 */
const processFund = async (records, doc, db) => {
  let transaction;
  try {
    // Start transaction
    await db.query("BEGIN");
    transaction = true;

    const timeseriesRecords = [
      ...records
        .filter((record) => record.fundid && record.valuationdate)
        .map((record) => {
          const valuationDate = parseAsDate(record.valuationdate);
          if (!valuationDate || isNaN(valuationDate)) {
            console.warn(`Invalid date for record: ${JSON.stringify(record)}`);
            return null;
          }

          return {
            valuation_date: valuationDate,
            aum: safeParseFloat(record.fundaum),
            nav: safeParseFloat(record.fundnav),
            units: safeParseInt(record.fundunits),
            ticker: record.fundid.trim().toUpperCase(),
          };
        }),
    ];

    const uniqueTickers = [...new Set(timeseriesRecords.map((r) => r.ticker))];
    const existingProducts = await db.query(
      `SELECT id, ticker FROM products WHERE UPPER(ticker) = ANY($1)`,
      [uniqueTickers]
    );

    const validTickers = new Set(
      existingProducts.rows.map((p) => p.ticker.toUpperCase())
    );
    const validRecords = timeseriesRecords.filter((r) =>
      validTickers.has(r.ticker)
    );

    if (validRecords.length > 0) {
      // Bulk upsert query with linking tables
      const query = `
        WITH existing_timeseries AS (
          SELECT pdt.id, pdt.valuation_date, p.ticker
          FROM product_daily_timeserieses pdt
          JOIN product_daily_timeserieses_product_lnk pdtpl ON pdt.id = pdtpl.product_daily_timeseries_id
          JOIN products p ON pdtpl.product_id = p.id
          WHERE pdt.created_at > NOW() - INTERVAL '7 days'
        ),
        timeseries_input AS (
          SELECT *
          FROM jsonb_to_recordset($1::jsonb) AS x(
            valuation_date timestamp,
            aum float,
            nav float,
            units integer,
            ticker text
          )
        ),
        inserted_timeseries AS (
          INSERT INTO product_daily_timeserieses (
            document_id, valuation_date, aum, nav, units, notes, created_at, updated_at, published_at
          )
          SELECT 
            gen_random_uuid(), x.valuation_date, x.aum, x.nav, x.units, x.ticker, NOW(), NOW(), NOW()
          FROM timeseries_input x
          LEFT JOIN existing_timeseries et ON et.valuation_date = x.valuation_date AND LOWER(et.ticker) = LOWER(x.ticker)
          WHERE et.id IS NULL
          RETURNING id, notes
        ),
        updated_timeseries AS (
          UPDATE product_daily_timeserieses pdt
          SET
            aum = x.aum,
            nav = x.nav,
            units = x.units,
            notes = x.ticker,
            updated_at = NOW()
          FROM timeseries_input x
          LEFT JOIN existing_timeseries et ON et.valuation_date = x.valuation_date AND LOWER(et.ticker) = LOWER(x.ticker)
          WHERE et.id IS NOT NULL
          RETURNING pdt.id, pdt.notes
        )
        INSERT INTO product_daily_timeserieses_product_lnk (product_daily_timeseries_id, product_id)
        SELECT combined_timeseries.id, p.id
        FROM (
          SELECT id, inserted_timeseries.notes FROM inserted_timeseries
          UNION
          SELECT id, updated_timeseries.notes FROM updated_timeseries
        ) combined_timeseries
        JOIN products p ON LOWER(p.ticker) = LOWER(combined_timeseries.notes)
        ON CONFLICT (product_daily_timeseries_id, product_id) DO NOTHING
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
        `Bulk upsert of ${validRecords.length} timeseries records completed`
      );

      await db.query("COMMIT");
      transaction = false;

      await db.query(
        `UPDATE daily_imports SET processed = true, notes = $1, updated_at = $2 WHERE document_id = $3`,
        [
          `Processed ${validRecords.length} valid timeseries records out of ${timeseriesRecords.length}`,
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
    console.error("Error in processFund:", e);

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
 * Fund Lambda handler function
 * Establishes database connection and processes fund data
 */
exports.handler = async (event) => {
  const pool = getDbPool();
  let client;

  try {
    client = await pool.connect();
    await client.query("SELECT 1");
    console.log("Database connection successful");
    const db = createDbConnection(client);
    await readFilesFromS3(
      FUND_FOLDER_PATH,
      db,
      processFund,
      event.syncId,
      event.isLast
    );

    return {
      statusCode: 200,
      body: JSON.stringify({
        message: "Nav timeseries data import completed successfully",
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
