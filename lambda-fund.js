const {
  getDbPool,
  createDbConnection,
  readFilesFromS3,
  parseAsDate,
  safeParseFloat,
  safeParseInt,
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
  try {
    const timeseriesRecords = [];
    timeseriesRecords.push(
      ...records
        .filter((record) => record.fundid)
        .map((record) => ({
          valuation_date: parseAsDate(record.valuationdate),
          aum: safeParseFloat(record.fundaum),
          nav: safeParseFloat(record.fundnav),
          units: safeParseInt(record.fundunits),
          ticker: record.fundid,
        }))
    );

    if (timeseriesRecords.length > 0) {
      // Bulk upsert query with linking tables
      const query = `
        WITH existing_timeseries AS (
          SELECT pdt.id, pdt.valuation_date, p.ticker
          FROM product_daily_timeserieses pdt
          JOIN product_daily_timeserieses_product_lnk pdtpl ON pdt.id = pdtpl.product_daily_timeseries_id
          JOIN products p ON pdtpl.product_id = p.id
        ),
        inserted_timeseries AS (
          INSERT INTO product_daily_timeserieses (
            document_id, valuation_date, aum, nav, units, created_at, updated_at, published_at
          )
          SELECT 
            gen_random_uuid(), x.valuation_date, x.aum, x.nav, x.units, NOW(), NOW(), NOW()
          FROM jsonb_to_recordset('${JSON.stringify(timeseriesRecords).replace(
            /'/g,
            "''"
          )}') AS x(
            valuation_date timestamp,
            aum float,
            nav float,
            units integer,
            ticker text
          )
          WHERE NOT EXISTS (
            SELECT 1 FROM existing_timeseries et 
            JOIN products p ON LOWER(p.ticker) = LOWER(et.ticker)
            WHERE et.valuation_date = x.valuation_date AND LOWER(p.ticker) = LOWER(x.ticker)
          )
          RETURNING id, valuation_date
        ),
        updated_timeseries AS (
          UPDATE product_daily_timeserieses pdt
          SET
            aum = x.aum,
            nav = x.nav,
            units = x.units,
            updated_at = NOW()
          FROM jsonb_to_recordset('${JSON.stringify(timeseriesRecords).replace(
            /'/g,
            "''"
          )}') AS x(
            valuation_date timestamp,
            aum float,
            nav float,
            units integer,
            ticker text
          )
          WHERE pdt.id IN (
            SELECT et.id FROM existing_timeseries et 
            JOIN products p ON LOWER(p.ticker) = LOWER(et.ticker)
            WHERE et.valuation_date = x.valuation_date AND LOWER(p.ticker) = LOWER(x.ticker)
          )
          RETURNING id, valuation_date
        )
        INSERT INTO product_daily_timeserieses_product_lnk (product_daily_timeseries_id, product_id)
        SELECT id, p.id
        FROM (
          SELECT id, inserted_timeseries.valuation_date FROM inserted_timeseries
          UNION
          SELECT id, updated_timeseries.valuation_date FROM updated_timeseries
        ) combined_timeseries
        JOIN jsonb_to_recordset('${JSON.stringify(timeseriesRecords).replace(
          /'/g,
          "''"
        )}') AS x(
          valuation_date timestamp,
          aum float,
          nav float,
          units integer,
          ticker text
        ) ON combined_timeseries.valuation_date = x.valuation_date
        JOIN products p ON LOWER(p.ticker) = LOWER(x.ticker)
        ON CONFLICT (product_daily_timeseries_id, product_id) DO NOTHING
      `;

      await db.query(query);
      console.log(
        `Bulk upsert of ${timeseriesRecords.length} timeseries records completed`
      );
    }

    await db.query(
      `UPDATE daily_imports SET processed = true, notes = $1, updated_at = $2 WHERE document_id = $3`,
      [
        `Processed ${timeseriesRecords.length} timeseries records`,
        new Date(),
        doc.document_id,
      ]
    );
  } catch (e) {
    console.error("Error in processFund:", e);
    await db.query(
      `UPDATE daily_imports SET processed = false, notes = $1, updated_at = $2 WHERE document_id = $3`,
      [e.toString(), new Date(), doc.document_id]
    );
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
    await readFilesFromS3(FUND_FOLDER_PATH, db, processFund);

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
      client.release();
    }
  }
};
