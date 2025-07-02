const {
  getDbPool,
  createDbConnection,
  readFilesFromS3,
  parseAsDate,
  safeParseFloat,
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
  try {
    const distributionRecords = [];
    distributionRecords.push(
      ...records
        .filter((record) => record.fundid)
        .map((record) => ({
          announce_date: parseAsDate(record.announcedate),
          ex_date: parseAsDate(record.exdate),
          record_date: parseAsDate(record.recorddate),
          pay_date: parseAsDate(record.paydate),
          net_amount: safeParseFloat(record.netamount),
          franking_level: safeParseFloat(record.frankinglevel),
          type: record.type,
          ticker: record.fundid,
        }))
    );

    if (distributionRecords.length > 0) {
      // Bulk upsert query with linking tables
      const query = `
        WITH existing_distributions AS (
          SELECT pd.id, pd.ex_date, p.ticker
          FROM product_distributions pd
          JOIN product_distributions_product_lnk pdpl ON pd.id = pdpl.product_distribution_id
          JOIN products p ON pdpl.product_id = p.id
        ),
        inserted_distributions AS (
          INSERT INTO product_distributions (
            document_id, announce_date, ex_date, record_date, pay_date, 
            net_amount, franking_level, type, created_at, updated_at, published_at
          )
          SELECT 
            gen_random_uuid(), x.announce_date, x.ex_date, x.record_date, x.pay_date,
            x.net_amount, x.franking_level, x.type, NOW(), NOW(), NOW()
          FROM jsonb_to_recordset('${JSON.stringify(
            distributionRecords
          ).replace(/'/g, "''")}') AS x(
            announce_date timestamp,
            ex_date timestamp,
            record_date timestamp,
            pay_date timestamp,
            net_amount float,
            franking_level float,
            type text,
            ticker text
          )
          WHERE NOT EXISTS (
            SELECT 1 FROM existing_distributions ed
            WHERE ed.ex_date = x.ex_date AND LOWER(ed.ticker) = LOWER(x.ticker)
          )
          RETURNING id, ex_date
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
            updated_at = NOW()
          FROM jsonb_to_recordset('${JSON.stringify(
            distributionRecords
          ).replace(/'/g, "''")}') AS x(
            announce_date timestamp,
            ex_date timestamp,
            record_date timestamp,
            pay_date timestamp,
            net_amount float,
            franking_level float,
            type text,
            ticker text
          )
          WHERE pd.id IN (
            SELECT ed.id FROM existing_distributions ed 
            WHERE ed.ex_date = x.ex_date AND LOWER(ed.ticker) = LOWER(x.ticker)
          )
          RETURNING id, pd.ex_date
        )
        INSERT INTO product_distributions_product_lnk (product_distribution_id, product_id)
        SELECT combined_distributions.id, p.id
        FROM (
          SELECT id, inserted_distributions.ex_date FROM inserted_distributions
          UNION
          SELECT id, updated_distributions.ex_date FROM updated_distributions
        ) combined_distributions
         JOIN jsonb_to_recordset('${JSON.stringify(distributionRecords).replace(
           /'/g,
           "''"
         )}') AS x(
          announce_date timestamp,
          ex_date timestamp,
          record_date timestamp,
          pay_date timestamp,
          net_amount float,
          franking_level float,
          type text,
          ticker text
        ) ON combined_distributions.ex_date = x.ex_date
        JOIN products p ON LOWER(p.ticker) = LOWER(x.ticker)
        ON CONFLICT (product_distribution_id, product_id) DO NOTHING
      `;

      await db.query(query);
      console.log(
        `Bulk upsert of ${distributionRecords.length} distribution records completed`
      );
    }

    await db.query(
      `UPDATE daily_imports SET processed = true, notes = $1, updated_at = $2 WHERE document_id = $3`,
      [
        `Processed ${distributionRecords.length} distribution records`,
        new Date(),
        doc.document_id,
      ]
    );
  } catch (e) {
    console.error("Error in processDistribution:", e);
    await db.query(
      `UPDATE daily_imports SET processed = false, notes = $1, updated_at = $2 WHERE document_id = $3`,
      [e.toString(), new Date(), doc.document_id]
    );
  }
};

/**
 * Distribution Lambda handler function
 * Establishes database connection and processes distribution data
 */
exports.handler = async (event) => {
  const pool = getDbPool();
  let client;

  try {
    client = await pool.connect();
    await client.query("SELECT 1");
    console.log("Database connection successful");
    const db = createDbConnection(client);
    await readFilesFromS3(DISTRIBUTION_FOLDER_PATH, db, processDistribution);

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
      client.release();
    }
  }
};
