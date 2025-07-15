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
  let transaction;
  
  try {
    // Start transaction
    await db.query('BEGIN');
    transaction = true;

    const timeseriesRecords = records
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
      })
      .filter(Boolean);

    if (timeseriesRecords.length === 0) {
      await db.query('COMMIT');
      await db.query(
        `UPDATE daily_imports SET processed = true, notes = $1, updated_at = $2 WHERE document_id = $3`,
        ['No valid records to process', new Date(), doc.document_id]
      );
      return;
    }

    // Get existing products to validate tickers
    const uniqueTickers = [...new Set(timeseriesRecords.map(r => r.ticker))];
    const existingProducts = await db.query(
      `SELECT id, ticker FROM products WHERE UPPER(ticker) = ANY($1)`,
      [uniqueTickers]
    );
    
    const validTickers = new Set(existingProducts.rows.map(p => p.ticker.toUpperCase()));
    const validRecords = timeseriesRecords.filter(r => validTickers.has(r.ticker));
    
    if (validRecords.length === 0) {
      await db.query('COMMIT');
      await db.query(
        `UPDATE daily_imports SET processed = true, notes = $1, updated_at = $2 WHERE document_id = $3`,
        ['No records with valid tickers found', new Date(), doc.document_id]
      );
      return;
    }

    console.log(`Processing ${validRecords.length} valid timeseries records`);

    // Process in smaller batches to avoid query size limits
    const BATCH_SIZE = 50;
    let processedCount = 0;
    
    for (let i = 0; i < validRecords.length; i += BATCH_SIZE) {
      const batch = validRecords.slice(i, i + BATCH_SIZE);
      await processBatch(batch, db);
      processedCount += batch.length;
      console.log(`Processed batch: ${processedCount}/${validRecords.length}`);
    }

    // Commit transaction
    await db.query('COMMIT');
    transaction = false;

    await db.query(
      `UPDATE daily_imports SET processed = true, notes = $1, updated_at = $2 WHERE document_id = $3`,
      [
        `Successfully processed ${processedCount} timeseries records`,
        new Date(),
        doc.document_id,
      ]
    );

    console.log(`Bulk upsert of ${processedCount} timeseries records completed`);

  } catch (e) {
    console.error("Error in processFund:", e);
    
    // Rollback transaction if it exists
    if (transaction) {
      try {
        await db.query('ROLLBACK');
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
 * Process a batch of timeseries records
 */
const processBatch = async (batch, db) => {
  // Create parameterized values for the batch
  const values = [];
  const placeholders = [];
  let paramIndex = 1;

  batch.forEach((record) => {
    placeholders.push(`($${paramIndex}, $${paramIndex + 1}, $${paramIndex + 2}, $${paramIndex + 3}, $${paramIndex + 4}, NOW(), NOW(), NOW())`);
    values.push(
      generateUuid(),
      record.valuation_date,
      record.aum,
      record.nav,
      record.units
    );
    paramIndex += 5;
  });

  // Step 1: Insert new timeseries records (ignore conflicts)
  const insertQuery = `
    INSERT INTO product_daily_timeserieses (
      document_id, valuation_date, aum, nav, units, created_at, updated_at, published_at
    ) VALUES ${placeholders.join(', ')}
    ON CONFLICT (valuation_date, product_id) DO NOTHING
    RETURNING id, valuation_date
  `;

  const insertResult = await db.query(insertQuery, values);
  console.log(`Inserted ${insertResult.rows.length} new timeseries records`);

  // Step 2: Update existing records
  const updatePromises = batch.map(async (record) => {
    return db.query(`
      UPDATE product_daily_timeserieses 
      SET aum = $1, nav = $2, units = $3, updated_at = NOW()
      WHERE valuation_date = $4 
      AND id IN (
        SELECT pdt.id 
        FROM product_daily_timeserieses pdt
        JOIN product_daily_timeserieses_product_lnk pdtpl ON pdt.id = pdtpl.product_daily_timeseries_id
        JOIN products p ON pdtpl.product_id = p.id
        WHERE UPPER(p.ticker) = $5
      )
    `, [
      record.aum,
      record.nav, 
      record.units,
      record.valuation_date,
      record.ticker
    ]);
  });

  await Promise.all(updatePromises);

  // Step 3: Create linking table entries for new records
  const linkingPromises = batch.map(async (record) => {
    return db.query(`
      INSERT INTO product_daily_timeserieses_product_lnk (product_daily_timeseries_id, product_id)
      SELECT pdt.id, p.id
      FROM product_daily_timeserieses pdt
      JOIN products p ON UPPER(p.ticker) = $1
      WHERE pdt.valuation_date = $2
      AND NOT EXISTS (
        SELECT 1 FROM product_daily_timeserieses_product_lnk existing
        WHERE existing.product_daily_timeseries_id = pdt.id 
        AND existing.product_id = p.id
      )
    `, [record.ticker, record.valuation_date]);
  });

  await Promise.all(linkingPromises);
};

/**
 * Generate a simple UUID
 */
const generateUuid = () => {
  return 'xxxxxxxx-xxxx-4xxx-yxxx-xxxxxxxxxxxx'.replace(/[xy]/g, function(c) {
    const r = Math.random() * 16 | 0;
    const v = c == 'x' ? r : (r & 0x3 | 0x8);
    return v.toString(16);
  });
};

/**
 * Fund Lambda handler function
 * Establishes database connection and processes fund data
 */
exports.handler = async (event) => {
  const pool = getDbPool();
  let client;

  try {
    // Get connection with timeout
    client = await Promise.race([
      pool.connect(),
      new Promise((_, reject) => 
        setTimeout(() => reject(new Error('Database connection timeout')), 10000)
      )
    ]);

    // Test connection
    await client.query("SELECT 1");
    console.log("Database connection successful");

    const db = createDbConnection(client);
    await readFilesFromS3(FUND_FOLDER_PATH, db, processFund);

    return {
      statusCode: 200,
      body: JSON.stringify({
        message: "Nav timeseries data import completed successfully",
        timestamp: new Date().toISOString()
      }),
    };

  } catch (error) {
    console.error("Lambda execution error:", error);
    
    return {
      statusCode: 500,
      body: JSON.stringify({ 
        error: error.message,
        timestamp: new Date().toISOString()
      }),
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