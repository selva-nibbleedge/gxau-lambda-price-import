const {
  getDbPool,
  createDbConnection,
  readFilesFromS3,
  parseAsDate,
  safeParseFloat,
} = require("./shared");

// S3 folder path for performance data
const PERFORMANCE_FOLDER_PATH = "gxaustralia/inbound/performance/";

/**
 * Processes fund performance data across multiple time periods
 * Handles performance metrics with tracking error and total return data
 *
 * @param {Array} records - Records from CSV
 * @param {Object} doc - Daily import document record
 * @param {Object} db - Database connection
 */
const processPerformance = async (records, doc, db) => {
  try {
    const performanceRecords = [];
    performanceRecords.push(
      ...records
        .filter((record) => record.fundid)
        .map((record) => ({
          as_of_date: parseAsDate(record["as_of_date"]),
          one_month: safeParseFloat(record["1mo"]),
          three_month: safeParseFloat(record["3mo"]),
          ytd: safeParseFloat(record["ytd"]),
          one_year: safeParseFloat(record["1yr"]),
          three_year: safeParseFloat(record["3yr"]),
          five_year: safeParseFloat(record["5yr"]),
          ten_year: safeParseFloat(record["10yr"]),
          inception: safeParseFloat(record["inception"]),
          one_month_in: safeParseFloat(record["1mo_in"]),
          three_month_in: safeParseFloat(record["3mo_in"]),
          ytd_in: safeParseFloat(record["ytd_in"]),
          one_year_in: safeParseFloat(record["1yr_in"]),
          three_year_in: safeParseFloat(record["3yr_in"]),
          five_year_in: safeParseFloat(record["5yr_in"]),
          ten_year_in: safeParseFloat(record["10yr_in"]),
          inception_in: safeParseFloat(record["inception_in"]),
          one_month_te: safeParseFloat(record["1mo_te"]),
          three_month_te: safeParseFloat(record["3mo_te"]),
          ytd_te: safeParseFloat(record["ytd_te"]),
          one_year_te: safeParseFloat(record["1yr_te"]),
          three_year_te: safeParseFloat(record["3yr_te"]),
          five_year_te: safeParseFloat(record["5yr_te"]),
          ten_year_te: safeParseFloat(record["10yr_te"]),
          inception_te: safeParseFloat(record["inception_te"]),
          one_month_td: safeParseFloat(record["1mo_td"]),
          three_month_td: safeParseFloat(record["3mo_td"]),
          ytd_td: safeParseFloat(record["ytd_td"]),
          one_year_td: safeParseFloat(record["1yr_td"]),
          three_year_td: safeParseFloat(record["3yr_td"]),
          five_year_td: safeParseFloat(record["5yr_td"]),
          ten_year_td: safeParseFloat(record["10yr_td"]),
          inception_td: safeParseFloat(record["inception_td"]),
          ticker: record.fundid,
        }))
    );

    if (performanceRecords.length > 0) {
      // Bulk upsert query with linking tables
      const query = `
        WITH existing_performances AS (
          SELECT pp.id, pp.as_of_date, p.ticker
          FROM product_performances pp
          JOIN product_performances_product_lnk pppl ON pp.id = pppl.product_performance_id
          JOIN products p ON pppl.product_id = p.id
        ),
        inserted_performances AS ( 
          INSERT INTO product_performances (
            document_id, as_of_date, one_month, three_month, ytd, one_year, three_year, five_year, ten_year, inception,
            one_month_in, three_month_in, ytd_in, one_year_in, three_year_in, five_year_in, ten_year_in, inception_in,
            one_month_te, three_month_te, ytd_te, one_year_te, three_year_te, five_year_te, ten_year_te, inception_te,
            one_month_td, three_month_td, ytd_td, one_year_td, three_year_td, five_year_td, ten_year_td, inception_td,
            created_at, updated_at, published_at
          )
          SELECT
            gen_random_uuid(), x.as_of_date, x.one_month, x.three_month, x.ytd, x.one_year, x.three_year, x.five_year, x.ten_year, x.inception,
            x.one_month_in, x.three_month_in, x.ytd_in, x.one_year_in, x.three_year_in, x.five_year_in, x.ten_year_in, x.inception_in,
            x.one_month_te, x.three_month_te, x.ytd_te, x.one_year_te, x.three_year_te, x.five_year_te, x.ten_year_te, x.inception_te,
            x.one_month_td, x.three_month_td, x.ytd_td, x.one_year_td, x.three_year_td, x.five_year_td, x.ten_year_td, x.inception_td,
            NOW(), NOW(), NOW()
          FROM jsonb_to_recordset('${JSON.stringify(performanceRecords).replace(
            /'/g,
            "''"
          )}') AS x(
            as_of_date timestamp,
            one_month float,
            three_month float,
            ytd float,
            one_year float,
            three_year float,
            five_year float,
            ten_year float,
            inception float,
            one_month_in float,
            three_month_in float,
            ytd_in float,
            one_year_in float,
            three_year_in float,
            five_year_in float,
            ten_year_in float,
            inception_in float,
            one_month_te float,
            three_month_te float,
            ytd_te float,
            one_year_te float,
            three_year_te float,
            five_year_te float,
            ten_year_te float,
            inception_te float,
            one_month_td float,
            three_month_td float,
            ytd_td float,
            one_year_td float,
            three_year_td float,
            five_year_td float,
            ten_year_td float,
            inception_td float,
            ticker text
          )
          WHERE NOT EXISTS (
            SELECT 1 FROM existing_performances ep
            JOIN products p ON LOWER(p.ticker) = LOWER(ep.ticker)
            WHERE ep.as_of_date = x.as_of_date AND LOWER(p.ticker) = LOWER(x.ticker)
          )
          RETURNING id, as_of_date
        ),
        updated_performances AS (
          UPDATE product_performances pp
          SET
            one_month = x.one_month,
            three_month = x.three_month,
            ytd = x.ytd,
            one_year = x.one_year,
            three_year = x.three_year,
            five_year = x.five_year,
            ten_year = x.ten_year,
            inception = x.inception,
            one_month_in = x.one_month_in,
            three_month_in = x.three_month_in,
            ytd_in = x.ytd_in,
            one_year_in = x.one_year_in,
            three_year_in = x.three_year_in,
            five_year_in = x.five_year_in,
            ten_year_in = x.ten_year_in,
            inception_in = x.inception_in,
            one_month_te = x.one_month_te,
            three_month_te = x.three_month_te,
            ytd_te = x.ytd_te,
            one_year_te = x.one_year_te,
            three_year_te = x.three_year_te,
            five_year_te = x.five_year_te,
            ten_year_te = x.ten_year_te,
            inception_te = x.inception_te,
            one_month_td = x.one_month_td,
            three_month_td = x.three_month_td,
            ytd_td = x.ytd_td,
            one_year_td = x.one_year_td,
            three_year_td = x.three_year_td,
            five_year_td = x.five_year_td,
            ten_year_td = x.ten_year_td,
            inception_td = x.inception_td,
            updated_at = NOW()
          FROM jsonb_to_recordset('${JSON.stringify(performanceRecords).replace(
            /'/g,
            "''"
          )}') AS x(
            as_of_date timestamp,
            one_month float,
            three_month float,
            ytd float,
            one_year float,
            three_year float,
            five_year float,
            ten_year float,
            inception float,
            one_month_in float,
            three_month_in float,
            ytd_in float,
            one_year_in float,
            three_year_in float,
            five_year_in float,
            ten_year_in float,
            inception_in float,
            one_month_te float,
            three_month_te float,
            ytd_te float,
            one_year_te float,
            three_year_te float,
            five_year_te float,
            ten_year_te float,
            inception_te float,
            one_month_td float,
            three_month_td float,
            ytd_td float,
            one_year_td float,
            three_year_td float,
            five_year_td float,
            ten_year_td float,
            inception_td float,
            ticker text
          )
          WHERE NOT EXISTS (
            SELECT 1 FROM existing_performances ep
            JOIN products p ON LOWER(p.ticker) = LOWER(ep.ticker)
            WHERE ep.as_of_date = x.as_of_date AND LOWER(p.ticker) = LOWER(x.ticker)
          )
          RETURNING id, as_of_date
        )
        INSERT INTO product_performances_product_lnk (product_performance_id, product_id)
        SELECT id, p.id
        FROM (
          SELECT id, inserted_performances.as_of_date FROM inserted_performances
          UNION
          SELECT id, updated_performances.as_of_date FROM updated_performances
        ) combined_performances
          JOIN jsonb_to_recordset('${JSON.stringify(performanceRecords).replace(
            /'/g,
            "''"
          )}') AS x(
            as_of_date timestamp,
            one_month float,
            three_month float,
            ytd float,
            one_year float,
            three_year float,
            five_year float,
            ten_year float,
            inception float,
            one_month_in float,
            three_month_in float,
            ytd_in float,
            one_year_in float,
            three_year_in float,
            five_year_in float,
            ten_year_in float,
            inception_in float,
            one_month_te float,
            three_month_te float,
            ytd_te float,
            one_year_te float,
            three_year_te float,
            five_year_te float,
            ten_year_te float,
            inception_te float,
            one_month_td float,
            three_month_td float,
            ytd_td float,
            one_year_td float,
            three_year_td float,
            five_year_td float,
            ten_year_td float,
            inception_td float,
            ticker text
          ) ON combined_performances.as_of_date = x.as_of_date
        JOIN products p ON LOWER(p.ticker) = LOWER(x.ticker)
        ON CONFLICT (product_performance_id, product_id) DO NOTHING
      `;

      await db.query(query);
      console.log(
        `Bulk upsert of ${performanceRecords.length} performance records completed`
      );
    }

    await db.query(
      `UPDATE daily_imports SET processed = true, notes = $1, updated_at = $2 WHERE document_id = $3`,
      [
        `Processed ${performanceRecords.length} performance records`,
        new Date(),
        doc.document_id,
      ]
    );
  } catch (e) {
    console.error("Error in processPerformance:", e);
    await db.query(
      `UPDATE daily_imports SET processed = false, notes = $1, updated_at = $2 WHERE document_id = $3`,
      [e.toString(), new Date(), doc.document_id]
    );
  }
};

/**
 * Performance Lambda handler function
 * Establishes database connection and processes performance data
 */
exports.handler = async (event) => {
  const pool = getDbPool();
  let client;

  try {
    client = await pool.connect();
    await client.query("SELECT 1");
    console.log("Database connection successful");
    const db = createDbConnection(client);
    await readFilesFromS3(PERFORMANCE_FOLDER_PATH, db, processPerformance);

    return {
      statusCode: 200,
      body: JSON.stringify({
        message: "Performance data import completed successfully",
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
