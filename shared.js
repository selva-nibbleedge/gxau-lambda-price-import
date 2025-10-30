/**
 * AWS Lambda Function for Importing Financial Data from S3 to Strapi CMS
 *
 * This Lambda function processes financial data files (CSV/XLSX) from S3 buckets and updates
 * a Strapi CMS database with direct PostgreSQL queries. It handles complex component relationships
 * and maintains data integrity through proper transaction management.
 *
 * Data Types Processed:
 * - Metrics: Portfolio characteristics and fund metrics
 * - Distribution: Distribution announcements and payments
 * - Fund: Daily timeseries data (NAV, AUM, units)
 * - Performance: Fund performance data across multiple time periods
 * - Leverage: Portfolio exposure information
 * - Metal: Gold product bar list files
 * - MSAL: Metal products bar list files
 * - PCF: Portfolio Composition Files with bulk upsert
 * - NAV History: Historical NAV data files
 */

const AWS = require("aws-sdk");
const { Pool } = require("pg");
const { parse } = require("csv-parse");
const XLSX = require("xlsx");
const { v4: uuidv4 } = require("uuid");
const { loadSecrets } = require("./secrets-helper");

// Global configuration loaded from Parameter Store
let config;

// AWS S3 clients - initialized after secrets are loaded
let s3Client;
let mediaS3Client;

// PostgreSQL connection pool for database operations
let pool;

/**
 * Initializes configuration from AWS Parameter Store
 * Called once on Lambda cold start to minimize API calls
 */
const initConfig = async () => {
  if (!config) {
    console.log("Loading secrets from Parameter Store...");
    config = await loadSecrets();
    console.log("Secrets loaded successfully");

    // Initialize S3 clients with loaded credentials
    s3Client = new AWS.S3({
      region: config.aws.priceData.region,
      accessKeyId: config.aws.priceData.accessKeyId,
      secretAccessKey: config.aws.priceData.secretAccessKey,
    });

    mediaS3Client = new AWS.S3({
      region: process.env.AWS_REGION,
      accessKeyId: config.aws.s3.accessKeyId,
      secretAccessKey: config.aws.s3.secretAccessKey,
    });
  }
  return config;
};

/**
 * Creates and returns a PostgreSQL connection pool
 * Uses configuration from Parameter Store
 */
const getDbPool = async () => {
  await initConfig();

  if (!pool) {
    pool = new Pool({
      host: config.db.host,
      port: config.db.port,
      database: config.db.database,
      user: config.db.username,
      password: config.db.password,
      ssl: config.db.ssl === "true" ? { rejectUnauthorized: false } : false,
      max: 20, // Maximum number of connections in pool
      idleTimeoutMillis: 30000, // Close idle connections after 30 seconds
      connectionTimeoutMillis: 2000, // Timeout for new connections
    });
  }
  return pool;
};

/**
 * Generates a UUID for new database records
 * Uses a simple implementation compatible with PostgreSQL
 */
const generateUuid = () => {
  return uuidv4();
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

// S3 folder path enumeration for different data types
const FolderPath = {
  METRICS: "gxaustralia/inbound/metrics/", // Portfolio characteristics
  DISTRIBUTION: "gxaustralia/inbound/distribution/", // Distribution announcements
  NAV_TIMESERIES: "gxaustralia/inbound/fund/", // Daily timeseries data
  NAV_HISTORY: "gxaustralia/inbound/nav/", // Historical NAV files
  PERFORMANCE: "gxaustralia/inbound/performance/", // Performance data
  LEVERAGE: "gxaustralia/inbound/leverage/", // Portfolio exposure
  METAL: "gxaustralia/inbound/gxmetals/", // Gold bar lists
  MSAL: "gxaustralia/inbound/msal/", // Metal bar lists
  PCF: "gxaustralia/inbound/pcf/", // Portfolio composition files
  YIELD: "gxaustralia/inbound/yield/", // Distribution yield data
};

// Utility functions for data processing

/**
 * Converts a readable stream to a Buffer
 * Used for processing S3 file downloads
 */
const streamToBuffer = async (stream) => {
  const chunks = [];
  for await (const chunk of stream) {
    chunks.push(Buffer.from(chunk));
  }
  return Buffer.concat(chunks);
};

/**
 * Parses CSV string data into JavaScript objects
 * Uses the csv-parse library with proper configuration
 */
const parseCSV = (csvString) => {
  return new Promise((resolve, reject) => {
    const records = [];
    const parser = parse({
      delimiter: ",",
      columns: true, // Use first row as column headers
      skip_empty_lines: true,
      trim: true, // Trim whitespace from values
    });

    parser.on("readable", function () {
      let record;
      while ((record = parser.read()) !== null) {
        records.push(record);
      }
    });

    parser.on("error", function (err) {
      reject(err);
    });

    parser.on("end", function () {
      resolve(records);
    });

    parser.write(csvString);
    parser.end();
  });
};

/**
 * Parses XLSX file buffer into JavaScript objects
 * Uses the xlsx library to read Excel files
 */
const parseXLSX = async (buffer) => {
  try {
    const workbook = XLSX.read(buffer, { type: "buffer" });
    const sheetName = workbook.SheetNames[0]; // Use first sheet
    const worksheet = workbook.Sheets[sheetName];
    const records = XLSX.utils.sheet_to_json(worksheet);
    return records;
  } catch (error) {
    console.error("Error parsing XLSX:", error);
    throw error;
  }
};

/**
 * Uploads a file buffer to the media S3 bucket
 * Returns the public URL of the uploaded file
 */
const uploadFileToMedia = async (fileBuffer, fileName, mimeType) => {
  await initConfig();

  try {
    const uploadParams = {
      Bucket: config.aws.s3.bucket,
      Key: fileName,
      Body: fileBuffer,
      ContentType: mimeType,
      ACL: "public-read",
    };

    await mediaS3Client.upload(uploadParams).promise();
    const url = `${config.aws.s3.baseUrl}/${fileName}`;
    console.log(`File uploaded successfully: ${url}`);
    return url;
  } catch (error) {
    console.error("Error uploading file:", error);
    throw error;
  }
};

/**
 * Extracts date from S3 file path
 * File paths follow pattern: folder/subfolder/type/YYYYMMDD/filename
 */
const getDateFromFileName = (file) => {
  if (file.split("/").length < 4) return "";
  const dateString = file.split("/")[3];
  return new Date(
    dateString.slice(0, 4) +
      "-" +
      dateString.slice(4, 6) +
      "-" +
      dateString.slice(6, 8)
  );
};

/**
 * Parses date string in DD/MM/YYYY format to Date object
 */
const parseAsDate = (dateStr) => {
  if (!dateStr) return null;
  const [day, month, year] = dateStr.split("/");
  return new Date(year + "-" + month + "-" + day);
};

/**
 * Safely parses a value to float, handling percentages and commas
 */
const safeParseFloat = (value) => {
  if (!value) return null;
  const cleanValue = String(value).replace("%", "").replace(/,/g, "").trim();
  if (isNaN(parseFloat(cleanValue))) return null;
  return parseFloat(cleanValue);
};

/**
 * Safely parses a value to integer, handling commas
 */
const safeParseInt = (value) => {
  if (!value) return null;
  const cleanValue = String(value).replace(/,/g, "").trim();
  if (isNaN(parseInt(cleanValue))) return null;
  return parseInt(cleanValue);
};

/**
 * Chunks an array into smaller arrays of a specified size
 */
const chunkArray = (array, size) => {
  const result = [];
  for (let i = 0; i < array.length; i += size) {
    result.push(array.slice(i, i + size));
  }
  return result;
};

/**
 * Downloads and processes CSV/XLSX files from S3
 * Optionally uploads files to media bucket for public access
 */
const downloadCsv = async (path, doc, uploadToMedia = false) => {
  try {
    const getObjectParams = {
      Bucket: "globalx-sftp-data",
      Key: path,
    };

    const response = await s3Client.getObject(getObjectParams).promise();
    const fileExtension = path.split(".").pop()?.toLowerCase();
    const fileBuffer = Buffer.isBuffer(response.Body)
      ? response.Body
      : await streamToBuffer(response.Body);

    let records;
    if (fileExtension === "xlsx") {
      records = await parseXLSX(fileBuffer);
    } else {
      const bodyContents = fileBuffer.toString("utf-8");
      records = await parseCSV(bodyContents);
    }

    if (uploadToMedia) {
      const fileName = path.split("/").pop();
      const uploadedFile = await uploadFileToMedia(
        fileBuffer,
        fileName,
        fileExtension === "xlsx"
          ? "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet"
          : "text/csv"
      );
      return { records, uploadedFile };
    } else {
      return { records, uploadedFile: null };
    }
  } catch (error) {
    console.error("Error downloading CSV:", error);
    throw error;
  }
};

/**
 * Reads and processes files from a specific S3 prefix
 * Handles file listing, grouping, and processing logic
 */
const readFilesFromS3 = async (prefix, db, processor, syncId, isLast) => {
  await initConfig();

  try {
    console.log("Reading files from S3", syncId);
    const type = prefix.split("/").length >= 3 ? prefix.split("/")[2] : null;
    if (!type) throw new Error(`Prefix is not valid: ${prefix}`);

    const importId = syncId || generateUuid();
    const existingSync = (
      await db.query(`SELECT * FROM sync_processes WHERE sync_id = $1`, [
        importId,
      ])
    ).rows[0];

    if (existingSync) {
      await db.query(
        `UPDATE sync_processes SET sync_status = 'processing', folder_path = 'ALL', message = $1, updated_at = NOW(), published_at = NOW() WHERE sync_id = $2`,
        [`Processing ${type} files from ${prefix}`, importId]
      );
    } else {
      await db.query(
        `INSERT INTO sync_processes (document_id, sync_id, folder_path, sync_status, progress, message, start_time, end_time, total_files, processed_files, current_file, files, error_details, created_at, updated_at, published_at) 
        VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16)`,
        [
          generateUuid(),
          importId,
          prefix,
          "starting",
          0,
          "Initializing sync process",
          new Date(),
          null,
          0,
          0,
          null,
          [],
          null,
          new Date(),
          new Date(),
          new Date(),
        ]
      );
    }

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

    // Create or update file list record
    console.log("Creating or updating file list record");
    let listRecord = (
      await db.query(
        `SELECT * FROM daily_imports WHERE type = $1 AND date >= $2 AND date < $3 AND file IS NULL LIMIT 1`,
        [
          type,
          new Date(new Date().setHours(0, 0, 0, 0)),
          new Date(new Date().setHours(24, 0, 0, 0)),
        ]
      )
    ).rows[0];

    if (!listRecord) {
      console.log("Creating file list record");
      listRecord = (
        await db.query(
          `INSERT INTO daily_imports (document_id, type, date, notes, data, processed, created_at, updated_at, published_at, sync_id) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10) RETURNING *`,
          [
            generateUuid(),
            type,
            new Date(),
            "File list",
            JSON.stringify(
              allContents
                .sort(
                  (a, b) => a.LastModified.getTime() - b.LastModified.getTime()
                )
                .map((obj) => obj.Key)
                .filter(Boolean)
            ),
            false,
            new Date(),
            new Date(),
            new Date(),
            importId,
          ]
        )
      ).rows[0];
    } else {
      console.log("Updating file list record");
      listRecord = (
        await db.query(
          `UPDATE daily_imports SET date = $1, data = $2, sync_id = $3, updated_at = NOW(), published_at = NOW() WHERE document_id = $4 RETURNING *`,
          [
            new Date(new Date().setHours(0, 0, 0, 0)),
            JSON.stringify(
              allContents
                .sort(
                  (a, b) => a.LastModified.getTime() - b.LastModified.getTime()
                )
                .map((obj) => obj.Key)
                .filter(Boolean)
            ),
            importId,
            listRecord.document_id,
          ]
        )
      ).rows[0];
    }

    await db.query(
      `UPDATE sync_processes SET sync_status = 'processing', message = $1, updated_at = NOW(), published_at = NOW() WHERE sync_id = $2`,
      [`Processing ${type} files from ${prefix}`, importId]
    );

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
    const secondLatestFolder =
      Array.from(subFolders).length >= 2
        ? Array.from(subFolders).slice(-2)[0]
        : null;
    const allFolders = [secondLatestFolder, latestFolder].filter(
      (x) => x !== undefined
    );

    await db.query(
      `UPDATE sync_processes SET total_files = total_files + $1, processed_files = 0, updated_at = NOW(), published_at = NOW() WHERE sync_id = $2`,
      [allFolders.length, importId]
    );

    if (secondLatestFolder) {
      console.log("Processing second latest folder:", secondLatestFolder);
      await processFolder(
        secondLatestFolder,
        allContents,
        type,
        db,
        processor,
        importId
      );
      await db.query(
        `UPDATE sync_processes SET processed_files = processed_files + 1, updated_at = NOW(), published_at = NOW() WHERE sync_id = $1`,
        [importId]
      );
    }

    if (latestFolder) {
      console.log("Processing latest folder:", latestFolder);
      await processFolder(
        latestFolder,
        allContents,
        type,
        db,
        processor,
        importId
      );
      if (isLast === true || isLast === undefined) {
        await db.query(
          `UPDATE sync_processes SET processed_files = processed_files + 1, sync_status = 'completed', message = 'Completed', end_time = NOW(), updated_at = NOW(), published_at = NOW() WHERE sync_id = $1`,
          [importId]
        );
      } else {
        await db.query(
          `UPDATE sync_processes SET processed_files = processed_files + 1, updated_at = NOW(), published_at = NOW() WHERE sync_id = $1`,
          [importId]
        );
      }
    }
  } catch (err) {
    console.error("Error listing objects", err);
    if (syncId) {
      await db.query(
        `UPDATE sync_processes SET sync_status = 'error', end_time = NOW(), updated_at = NOW(), published_at = NOW(), message = $1 WHERE sync_id = $2`,
        [err.toString().substring(0, 1000), syncId]
      );
    }
    throw err;
  }
};

/**
 * Processes all files in a specific date folder
 * Handles file grouping, deduplication, and processing dispatch
 */
const processFolder = async (
  folder,
  allContents,
  type,
  db,
  processor,
  importId
) => {
  console.log("Processing folder:", folder);

  await db.query(
    `UPDATE sync_processes SET message = $1, current_file = $2, updated_at = NOW(), published_at = NOW() WHERE sync_id = $3`,
    [
      `Processing ${type}...`,
      type.charAt(0).toUpperCase() + type.slice(1),
      importId,
    ]
  );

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

  if (type !== "pcf" && type !== "nav") {
    // Process regular data files
    for (const file of csvFiles) {
      console.log("Processing file:", file.Key);

      let dataRecord = (
        await db.query(`SELECT * FROM daily_imports WHERE file = $1 LIMIT 1`, [
          file.Key,
        ])
      ).rows[0];

      if (!dataRecord || !dataRecord.processed) {
        if (!dataRecord) {
          dataRecord = (
            await db.query(
              `INSERT INTO daily_imports (document_id, file, type, date, created_at, updated_at, published_at, sync_id) VALUES ($1, $2, $3, $4, $5, $6, $7, $8) RETURNING *`,
              [
                generateUuid(),
                file.Key,
                type,
                new Date(),
                new Date(),
                new Date(),
                new Date(),
                importId,
              ]
            )
          ).rows[0];
        }

        const { records, uploadedFile } = await downloadCsv(
          file.Key,
          dataRecord,
          type === "gxmetals" || type === "msal"
        );

        await db.query(
          `UPDATE daily_imports SET data = $1, notes = $2, sync_id = $3, updated_at = NOW(), published_at = NOW() WHERE document_id = $4`,
          [
            JSON.stringify(records, null, 2),
            records.length === 0 ? "No records found in csv" : null,
            importId,
            dataRecord.document_id,
          ]
        );

        // Dispatch to appropriate processor
        if (type === "metrics") {
          await processor(records[0], dataRecord, db);
        } else if (type === "distribution") {
          await processor(records, dataRecord, db);
        } else if (type === "fund") {
          await processor(records, dataRecord, db);
        } else if (type === "performance") {
          await processor(records, dataRecord, db);
        } else if (type === "leverage") {
          await processor(records, dataRecord, db);
        } else if (type === "gxmetals") {
          await processor(records, dataRecord, uploadedFile, db);
        } else if (type === "msal") {
          await processor(records, dataRecord, uploadedFile, db);
        } else if (type === "yield") {
          await processor(records, dataRecord, db);
        }

        // Rate limiting to avoid overwhelming the database
        await new Promise((resolve) => setTimeout(resolve, 1000));
      }
    }
  } else {
    // Process PCF and NAV files (require both CSV and XLSX)
    for (const [key, value] of Object.entries(fileGroups)) {
      const csvFile = value.find((file) => file.Key.endsWith(".csv"));
      const xlsxFile = value.find((file) => file.Key.endsWith(".xlsx"));
      let file = csvFile || xlsxFile;
      if (type === "pcf") {
        const ticker = file.Key.split("/")[4].split("_")[1];
        if (
          ticker.toLowerCase() === "eeth" ||
          ticker.toLowerCase() === "ebtc"
        ) {
          file = xlsxFile;
        }
      }

      if (!file) {
        console.log("No file found for group:", key);
        continue;
      }

      let dataRecord = (
        await db.query(`SELECT * FROM daily_imports WHERE file = $1 LIMIT 1`, [
          file.Key,
        ])
      ).rows[0];

      if (!dataRecord || !dataRecord.processed) {
        if (!dataRecord) {
          dataRecord = (
            await db.query(
              `INSERT INTO daily_imports (document_id, file, type, date, created_at, updated_at, published_at, sync_id) VALUES ($1, $2, $3, $4, $5, $6, $7, $8) RETURNING *`,
              [
                generateUuid(),
                file.Key,
                type,
                new Date(),
                new Date(),
                new Date(),
                new Date(),
                importId,
              ]
            )
          ).rows[0];
        }

        let uploadedFile = "";
        let records;

        if (file.Key.endsWith(".xlsx")) {
          const result = await downloadCsv(file.Key, dataRecord, true);
          uploadedFile = result.uploadedFile;
          records = result.records;
        } else {
          const result = await downloadCsv(file.Key, dataRecord, false);
          records = result.records;

          if (xlsxFile) {
            const xlsxResult = await downloadCsv(
              xlsxFile.Key,
              dataRecord,
              true
            );
            uploadedFile = xlsxResult.uploadedFile;
          }
        }

        await db.query(
          `UPDATE daily_imports SET data = $1, notes = $2, sync_id = $3, updated_at = NOW(), published_at = NOW() WHERE document_id = $4`,
          [
            JSON.stringify(records, null, 2),
            records.length === 0 ? "No records found in csv" : null,
            importId,
            dataRecord.document_id,
          ]
        );

        if (type === "pcf") {
          await processor(records, dataRecord, uploadedFile, db);
        } else if (type === "nav") {
          await processor(records, dataRecord, uploadedFile, db);
        }
        await new Promise((resolve) => setTimeout(resolve, 1000));
      }
    }
  }
};

module.exports = {
  getDbPool,
  generateUuid,
  createDbConnection,
  readFilesFromS3,
  getDateFromFileName,
  parseAsDate,
  safeParseFloat,
  safeParseInt,
  chunkArray,
};
