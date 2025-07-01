const {
  getDbPool,
  generateUuid,
  findProductByTicker,
  updateDailyImport,
  getDateFromFileName,
  parseAsDate,
  safeParseFloat,
  safeParseInt,
  downloadCsv,
  s3Client,
} = require("./shared");

// S3 folder path for fund data
const FUND_FOLDER_PATH = "gxaustralia/inbound/fund/";

/**
 * Processes daily fund timeseries data (NAV, AUM, units)
 * Updates product daily timeseries records with linking tables
 *
 * @param {Array} records - Records from CSV
 * @param {Object} doc - Daily import document record
 * @param {String} uploadedFile - Uploaded file URL (not used for fund)
 * @param {Object} client - Database client
 */
const processFund = async (records, doc, uploadedFile, client) => {
  try {
    for (const record of records) {
      if (!record.fundid) continue;

      const product = await findProductByTicker(client, record.fundid);
      if (!product) continue;

      const timeseriesData = {
        valuation_date: parseAsDate(record.valuationdate),
        aum: safeParseFloat(record.fundaum),
        nav: safeParseFloat(record.fundnav),
        units: safeParseInt(record.fundunits),
      };

      // Check if timeseries record already exists
      const existingTimeseries = await client.query(
        `SELECT pdt.* FROM product_daily_timeserieses pdt
        JOIN product_daily_timeserieses_product_lnk pdtpl ON pdt.id = pdtpl.product_daily_timeseries_id
         WHERE pdtpl.product_id = $1 AND pdt.valuation_date = $2`,
        [product.id, parseAsDate(record.valuationdate)]
      );

      if (existingTimeseries.rows.length > 0) {
        // Update existing timeseries
        const timeseriesId = existingTimeseries.rows[0].id;
        const columns = Object.keys(timeseriesData);
        const values = Object.values(timeseriesData);
        const setClause = columns
          .map((col, idx) => `${col} = $${idx + 2}`)
          .join(", ");

        await client.query(
          `UPDATE product_daily_timeserieses SET ${setClause}, updated_at = NOW() WHERE id = $1`,
          [timeseriesId, ...values]
        );
      } else {
        // Create new timeseries record
        const documentId = generateUuid();
        const columns = Object.keys(timeseriesData);
        const values = Object.values(timeseriesData);
        const placeholders = columns.map((_, idx) => `$${idx + 2}`).join(", ");

        const insertResult = await client.query(
          `INSERT INTO product_daily_timeserieses (document_id, ${columns.join(
            ", "
          )}, created_at, updated_at) 
           VALUES ($1, ${placeholders}, NOW(), NOW()) RETURNING id`,
          [documentId, ...values]
        );

        const timeseriesId = insertResult.rows[0].id;

        // Create linking record
        await client.query(
          `INSERT INTO product_daily_timeserieses_product_lnk (product_daily_timeseries_id, product_id) VALUES ($1, $2)`,
          [timeseriesId, product.id]
        );
      }
    }

    await updateDailyImport(client, doc.documentId, { processed: true });
  } catch (e) {
    console.error("Error in processFund:", e);
    await updateDailyImport(client, doc.documentId, {
      notes: e.toString(),
      processed: false,
    });
  }
};

/**
 * Processes all files in a specific date folder for fund data
 */
const processFundFolder = async (client, folder, allContents, type) => {
  console.log("Processing folder:", folder);

  // Filter files for this folder
  const allFiles = allContents
    .filter((x) => x.Key.includes(folder))
    .filter((x) => x.Key.endsWith(".csv") || x.Key.endsWith(".xlsx"));

  // Group files by base name (prefer CSV over XLSX)
  const fileGroups = allFiles.reduce((acc, file) => {
    const baseName = file.Key.replace(/\.[^/.]+$/, "");
    if (!acc[baseName]) {
      acc[baseName] = [];
    }
    acc[baseName].push(file);
    return acc;
  }, {});

  const csvFiles = Object.values(fileGroups)
    .map((group) => {
      const csvFile = group.find((file) => file.Key.endsWith(".csv"));
      return csvFile || group.find((file) => file.Key.endsWith(".xlsx"));
    })
    .filter(Boolean);

  // Process regular data files
  for (const file of csvFiles) {
    console.log("Processing file:", file.Key);

    let dataRecord = await client.query(
      `SELECT * FROM daily_imports WHERE LOWER(file) = LOWER($1) LIMIT 1`,
      [file.Key]
    );

    if (dataRecord.rows.length === 0 || !dataRecord.rows[0].processed) {
      if (dataRecord.rows.length === 0) {
        // Create new record
        const documentId = generateUuid();
        const insertResult = await client.query(
          `INSERT INTO daily_imports (document_id, file, type, date, created_at, updated_at)
           VALUES ($1, $2, $3, $4, NOW(), NOW()) RETURNING *`,
          [documentId, file.Key, type, new Date()]
        );
        dataRecord = { rows: [{ ...insertResult.rows[0], documentId }] };
      }

      const { records, uploadedFile } = await downloadCsv(
        file.Key,
        dataRecord.rows[0],
        false // fund doesn't need file upload
      );

      await client.query(
        `UPDATE daily_imports SET notes = $1, data = $2, updated_at = NOW() 
         WHERE document_id = $3`,
        [
          records.length === 0 ? "No records found in csv" : null,
          JSON.stringify(records),
          dataRecord.rows[0].document_id,
        ]
      );

      // Process the records
      await processFund(
        records,
        { documentId: dataRecord.rows[0].document_id },
        uploadedFile,
        client
      );
    }

    // Rate limiting to avoid overwhelming the database
    await new Promise((resolve) => setTimeout(resolve, 5000));
  }
};

/**
 * Custom readFilesFromS3 function specifically for fund
 */
const readFundFromS3 = async (client) => {
  const prefix = FUND_FOLDER_PATH;
  const type = prefix.split("/").length >= 3 ? prefix.split("/")[2] : null;
  if (!type) throw new Error(`Prefix is not valid: ${prefix}`);

  // S3 file listing with pagination
  const params = { Bucket: "globalx-sftp-data", Prefix: prefix };
  let allContents = [];
  let continuationToken = undefined;

  do {
    const data = await s3Client
      .listObjectsV2({
        ...params,
        ContinuationToken: continuationToken,
      })
      .promise();
    allContents.push(...(data.Contents || []));
    continuationToken = data.NextContinuationToken;
  } while (continuationToken);

  // Find or create file list record
  const today = new Date();
  const startOfDay = new Date(today.setHours(0, 0, 0, 0));
  const endOfDay = new Date(today.setHours(24, 0, 0, 0));

  let listRecord = await client.query(
    `SELECT * FROM daily_imports 
     WHERE type = $1 AND date >= $2 AND date < $3 AND file IS NULL 
     LIMIT 1`,
    [type, startOfDay, endOfDay]
  );

  const fileList = allContents
    .sort((a, b) => a.LastModified.getTime() - b.LastModified.getTime())
    .map((obj) => obj.Key)
    .filter(Boolean);

  if (listRecord.rows.length === 0) {
    // Create new record
    const documentId = generateUuid();
    const insertResult = await client.query(
      `INSERT INTO daily_imports (document_id, type, date, notes, data, processed, created_at, updated_at)
       VALUES ($1, $2, $3, $4, $5, $6, NOW(), NOW()) RETURNING *`,
      [
        documentId,
        type,
        new Date(),
        "File list",
        JSON.stringify(fileList),
        false,
      ]
    );
    listRecord = { rows: [{ ...insertResult.rows[0], documentId }] };
  } else {
    // Update existing record
    await client.query(
      `UPDATE daily_imports SET date = $1, data = $2, updated_at = NOW() 
       WHERE document_id = $3`,
      [new Date(), JSON.stringify(fileList), listRecord.rows[0].document_id]
    );
  }

  // Extract date-based sub-folders
  const subFolders = [
    ...new Set(
      allContents
        .sort((a, b) => a.LastModified.getTime() - b.LastModified.getTime())
        .map((obj) => {
          const parts = obj.Key.split("/");
          return parts.length > 4 ? parts.slice(0, 4).join("/") : null;
        })
        .filter(Boolean)
        .filter((x) => {
          const date = getDateFromFileName(x);
          return date instanceof Date && !isNaN(date.getTime());
        })
    ),
  ];

  // Process latest folders (current and previous day)
  const latestFolder = Array.from(subFolders).pop();
  const secondLatestFolder = Array.from(subFolders).slice(-2)[0];

  if (secondLatestFolder) {
    console.log("Processing second latest folder:", secondLatestFolder);
    await processFundFolder(client, secondLatestFolder, allContents, type);
  }

  if (latestFolder) {
    console.log("Processing latest folder:", latestFolder);
    await processFundFolder(client, latestFolder, allContents, type);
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

    await readFundFromS3(client);

    return {
      statusCode: 200,
      body: JSON.stringify({
        message: "Fund data import completed successfully",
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
