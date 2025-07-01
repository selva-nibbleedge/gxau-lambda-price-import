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

// AWS S3 client for accessing price data bucket
const s3Client = new AWS.S3({
  region: process.env.AWS_PRICEDATA_REGION,
  accessKeyId: process.env.AWS_PRICEDATA_ACCESS_KEY_ID,
  secretAccessKey: process.env.AWS_PRICEDATA_SECRET_ACCESS_KEY,
});

// AWS S3 client for uploading files to media bucket
const mediaS3Client = new AWS.S3({
  region: process.env.AWS_REGION,
  accessKeyId: process.env.AWS_S3_ACCESS_KEY_ID,
  secretAccessKey: process.env.AWS_S3_ACCESS_SECRET,
});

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

/**
 * ComponentManager handles Strapi's complex component system
 *
 * Strapi components are stored in separate tables with a linking system:
 * - Component data goes in component-specific tables (e.g., components_section_fund_overviews)
 * - Relationships are stored in linking tables with _cmps suffix (e.g., products_cmps)
 * - Linking tables contain: entity_id, cmp_id, component_type, field, order
 * - Components can be nested infinitely deep
 */
class ComponentManager {
  constructor(client) {
    this.client = client;
  }

  /**
   * Generates a UUID for new database records
   * Uses a simple implementation compatible with PostgreSQL
   */
  generateUuid() {
    return "xxxxxxxx-xxxx-4xxx-yxxx-xxxxxxxxxxxx".replace(
      /[xy]/g,
      function (c) {
        const r = (Math.random() * 16) | 0;
        const v = c == "x" ? r : (r & 0x3) | 0x8;
        return v.toString(16);
      }
    );
  }

  /**
   * Converts component type to database table name
   * Example: "component.info-list-card" -> "components_component_info_list_cards"
   */
  getComponentTableName(componentType) {
    const [category, name] = componentType.split(".");
    const cleanName = name.replace(/-/g, "_");
    // Only add 's' if the name doesn't already end with 's'
    const pluralName = cleanName.endsWith("s") ? cleanName : cleanName + "s";
    return `components_${category}_${pluralName}`;
  }

  /**
   * Converts camelCase field names to snake_case for database columns
   * Strapi uses camelCase in API but snake_case in database
   */
  camelToSnakeCase(str) {
    return str.replace(/[A-Z]/g, (letter) => `_${letter.toLowerCase()}`);
  }

  /**
   * Filters component data to remove nested components and metadata
   * Only keeps fields that should be stored directly in the component table
   */
  filterComponentData(data) {
    const filtered = {};
    for (const [key, value] of Object.entries(data)) {
      // Skip metadata and nested components
      if (key === "__component" || key === "id") continue;

      // Skip nested components (they're handled separately)
      if (
        value &&
        typeof value === "object" &&
        (value.__component || (Array.isArray(value) && value[0]?.__component))
      ) {
        continue;
      }

      filtered[key] = value;
    }
    return filtered;
  }

  /**
   * Creates or updates a component in its specific table
   * Returns the component ID for linking purposes
   */
  async upsertComponent(componentType, data, existingId = null) {
    const tableName = this.getComponentTableName(componentType);
    const filteredData = this.filterComponentData(data);

    // Convert camelCase keys to snake_case for database
    const dbData = {};
    for (const [key, value] of Object.entries(filteredData)) {
      dbData[this.camelToSnakeCase(key)] = value;
    }

    const columns = Object.keys(dbData);
    const values = Object.values(dbData);

    try {
      if (existingId) {
        // Update existing component
        if (columns.length === 0) {
          // No data to update, component already exists
          return existingId;
        } else {
          const setClause = columns
            .map((col, idx) => `${col} = $${idx + 2}`)
            .join(", ");
          const query = `UPDATE ${tableName} SET ${setClause} WHERE id = $1 RETURNING id`;
          const result = await this.client.query(query, [
            existingId,
            ...values,
          ]);
          return result.rows[0].id;
        }
      } else {
        // Create new component (component tables don't have timestamps or document_id)
        if (columns.length === 0) {
          // No data columns, create minimal component record
          const query = `INSERT INTO ${tableName} DEFAULT VALUES RETURNING id`;
          const result = await this.client.query(query);
          return result.rows[0].id;
        } else {
          const placeholders = columns
            .map((_, idx) => `$${idx + 1}`)
            .join(", ");
          const query = `INSERT INTO ${tableName} (${columns.join(
            ", "
          )}) VALUES (${placeholders}) RETURNING id`;
          const result = await this.client.query(query, values);
          return result.rows[0].id;
        }
      }
    } catch (error) {
      console.error(`Error upserting component ${componentType}:`, error);
      console.error("Table name:", tableName);
      console.error("Data:", dbData);

      // Check if it's a missing table error
      if (error.code === "42P01") {
        console.error(
          `Component table ${tableName} does not exist. This might indicate a schema mismatch.`
        );
      }
      // Check if it's a missing column error
      if (error.code === "42703") {
        console.error(
          `Missing column in table ${tableName}. This might indicate a schema mismatch.`
        );
      }

      throw error;
    }
  }

  /**
   * Creates or updates a link between parent entity and component
   * Uses the _cmps linking table pattern
   */
  async linkComponent(
    parentTable,
    parentId,
    componentId,
    componentType,
    field,
    order = 0
  ) {
    const linkTable = `${parentTable}_cmps`;

    try {
      // Check if link already exists at this position
      const existingLink = await this.client.query(
        `SELECT id FROM ${linkTable} WHERE entity_id = $1 AND field = $2 AND "order" = $3`,
        [parentId, field, order]
      );

      if (existingLink.rows.length === 0) {
        // Create new link
        await this.client.query(
          `INSERT INTO ${linkTable} (entity_id, cmp_id, component_type, field, "order") VALUES ($1, $2, $3, $4, $5)`,
          [parentId, componentId, componentType, field, order]
        );
      } else {
        // Update existing link
        await this.client.query(
          `UPDATE ${linkTable} SET cmp_id = $1, component_type = $2 WHERE entity_id = $3 AND field = $4 AND "order" = $5`,
          [componentId, componentType, parentId, field, order]
        );
      }
    } catch (error) {
      console.error(
        `Error linking component ${componentType} to ${parentTable}:`,
        error
      );
      throw error;
    }
  }

  /**
   * Removes all component links for a specific field
   * Used before updating to avoid orphaned links
   */
  async clearComponentLinks(parentTable, parentId, field) {
    const linkTable = `${parentTable}_cmps`;
    try {
      await this.client.query(
        `DELETE FROM ${linkTable} WHERE entity_id = $1 AND field = $2`,
        [parentId, field]
      );
    } catch (error) {
      console.error(
        `Error clearing component links for ${parentTable}.${field}:`,
        error
      );
      throw error;
    }
  }

  /**
   * Recursively processes components and their nested components
   * This is the core method that handles Strapi's component system
   *
   * Process:
   * 1. Clear existing links for each field
   * 2. Process each component (single or array)
   * 3. Extract and recursively process nested components
   * 4. Create component links with proper ordering
   */
  async processComponents(componentData, parentTable, parentId) {
    for (const [field, value] of Object.entries(componentData)) {
      if (field === "__component") continue;

      try {
        // Clear existing links for this field to avoid orphaned data
        await this.clearComponentLinks(parentTable, parentId, field);

        if (Array.isArray(value) && value.length > 0 && value[0]?.__component) {
          // Handle repeatable components (arrays)
          for (let i = 0; i < value.length; i++) {
            const item = value[i];

            // Create/update the component record
            const componentId = await this.upsertComponent(
              item.__component,
              item
            );

            // Extract nested components from this component
            const nestedComponents = this.extractNestedComponents(item);

            // Recursively process nested components
            if (Object.keys(nestedComponents).length > 0) {
              await this.processComponents(
                nestedComponents,
                this.getComponentTableName(item.__component),
                componentId
              );
            }

            // Link this component to its parent with proper order
            await this.linkComponent(
              parentTable,
              parentId,
              componentId,
              item.__component,
              field,
              i
            );
          }
        } else if (value && typeof value === "object" && value.__component) {
          // Handle single component
          const componentId = await this.upsertComponent(
            value.__component,
            value
          );

          // Extract nested components
          const nestedComponents = this.extractNestedComponents(value);

          // Recursively process nested components
          if (Object.keys(nestedComponents).length > 0) {
            await this.processComponents(
              nestedComponents,
              this.getComponentTableName(value.__component),
              componentId
            );
          }

          // Link this component to its parent
          await this.linkComponent(
            parentTable,
            parentId,
            componentId,
            value.__component,
            field,
            0
          );
        }
      } catch (error) {
        console.error(`Error processing component field ${field}:`, error);
        throw error;
      }
    }
  }

  /**
   * Extracts nested components from a component object
   * Returns only the fields that contain other components
   */
  extractNestedComponents(componentData) {
    const nestedComponents = {};
    for (const [nestedField, nestedValue] of Object.entries(componentData)) {
      if (
        nestedValue &&
        typeof nestedValue === "object" &&
        (nestedValue.__component ||
          (Array.isArray(nestedValue) && nestedValue[0]?.__component))
      ) {
        nestedComponents[nestedField] = nestedValue;
      }
    }
    return nestedComponents;
  }
}

/**
 * Creates a mock Strapi object that translates Strapi API calls to direct SQL queries
 * This allows the Lambda to use the same code structure as the original cron job
 * while executing direct database operations for better performance
 */
const createMockStrapi = (client) => {
  const componentManager = new ComponentManager(client);

  return {
    client: client, // Direct database client access
    componentManager: componentManager, // Component management system

    /**
     * Mock documents API that translates content types to database tables
     * Handles the standard CRUD operations with component support
     */
    documents: (contentType) => {
      // Convert API content type to database table name
      // Example: "api::product.product" -> "products"
      // Example: "api::daily-import.daily-import" -> "daily_imports"
      const withoutApi = contentType.replace("api::", "");
      const parts = withoutApi.split(".");
      const modelName = parts[parts.length - 1]; // Take the last part after the dot
      const baseTableName = modelName.replace(/-/g, "_"); // Convert hyphens to underscores
      const tableName = baseTableName.endsWith("s")
        ? baseTableName
        : baseTableName + "s";

      return {
        /**
         * Finds the first record matching the given filters
         * Supports component population for complex data structures
         */
        async findFirst(options = {}) {
          let query = `SELECT * FROM ${tableName}`;
          const params = [];
          let paramCount = 0;

          // Build WHERE clause from filters
          if (options.filters) {
            const conditions = [];
            for (const [field, filter] of Object.entries(options.filters)) {
              if (field === "documentId" && filter.$eq) {
                paramCount++;
                conditions.push(`document_id = $${paramCount}`);
                params.push(filter.$eq);
              } else if (filter.$eq) {
                paramCount++;
                conditions.push(`${field} = $${paramCount}`);
                params.push(filter.$eq);
              } else if (filter.$eqi) {
                // Case-insensitive equality
                paramCount++;
                conditions.push(`LOWER(${field}) = LOWER($${paramCount})`);
                params.push(filter.$eqi);
              } else if (filter.$gte && filter.$lt) {
                // Date range queries
                paramCount++;
                conditions.push(`${field} >= $${paramCount}`);
                params.push(filter.$gte);
                paramCount++;
                conditions.push(`${field} < $${paramCount}`);
                params.push(filter.$lt);
              } else if (filter.documentId?.$eq) {
                paramCount++;
                conditions.push(`document_id = $${paramCount}`);
                params.push(filter.documentId.$eq);
              }
            }
            if (conditions.length > 0) {
              query += ` WHERE ${conditions.join(" AND ")}`;
            }
          }

          query += " LIMIT 1";

          try {
            const result = await client.query(query, params);
            if (result.rows.length === 0) {
              console.log(`No records found in ${tableName}`);
              return null;
            }

            const record = result.rows[0];

            // Handle component population if requested
            if (options.populate) {
              await populateComponents(
                record,
                tableName,
                options.populate,
                client,
                componentManager
              );
            }

            return { ...record, documentId: record.document_id };
          } catch (error) {
            console.error(`Error in findFirst for ${tableName}:`, error);
            throw error;
          }
        },

        /**
         * Creates a new record with component support
         * Separates regular fields from component fields for proper processing
         */
        async create(options) {
          const { data } = options;
          const documentId = componentManager.generateUuid();

          // Separate component fields from regular database fields
          const regularFields = {};
          const componentFields = {};

          for (const [key, value] of Object.entries(data)) {
            if (
              value &&
              typeof value === "object" &&
              (value.__component ||
                (Array.isArray(value) && value[0]?.__component))
            ) {
              componentFields[key] = value;
            } else {
              regularFields[key] = value;
            }
          }

          try {
            // Insert main record first
            const columns = Object.keys(regularFields);
            const values = Object.values(regularFields).map((value) => {
              // Serialize arrays and objects to JSON for database storage
              if (
                Array.isArray(value) ||
                (typeof value === "object" &&
                  value !== null &&
                  !(value instanceof Date))
              ) {
                return JSON.stringify(value);
              }
              return value;
            });
            const placeholders = columns
              .map((_, idx) => `$${idx + 2}`)
              .join(", ");

            const insertQuery = `INSERT INTO ${tableName} (document_id, ${columns.join(
              ", "
            )}, created_at, updated_at) 
                                VALUES ($1, ${placeholders}, NOW(), NOW()) RETURNING id, document_id`;
            const result = await client.query(insertQuery, [
              documentId,
              ...values,
            ]);
            const newRecord = result.rows[0];

            // Process components after main record is created
            if (Object.keys(componentFields).length > 0) {
              await componentManager.processComponents(
                componentFields,
                tableName,
                newRecord.id
              );
            }

            return {
              ...newRecord,
              documentId: newRecord.document_id,
              ...regularFields,
            };
          } catch (error) {
            console.error(`Error creating record in ${tableName}:`, error);
            throw error;
          }
        },

        /**
         * Updates an existing record with component support
         * Handles both regular field updates and component modifications
         */
        async update(options) {
          const { documentId, data } = options;

          try {
            // Get existing record IDs
            const existingResult = await client.query(
              `SELECT id FROM ${tableName} WHERE document_id = $1`,
              [documentId]
            );
            if (existingResult.rows.length === 0) {
              throw new Error(`Record not found: ${documentId}`);
            }

            // For products table, handle multiple records with same document_id
            const recordIds = existingResult.rows.map((row) => row.id);
            const primaryRecordId = recordIds[0]; // Use first record for component operations

            // Separate component fields from regular fields
            const regularFields = {};
            const componentFields = {};

            for (const [key, value] of Object.entries(data)) {
              if (
                value &&
                typeof value === "object" &&
                (value.__component ||
                  (Array.isArray(value) && value[0]?.__component))
              ) {
                componentFields[key] = value;
              } else {
                regularFields[key] = value;
              }
            }

            // Update main record(s) if there are regular fields
            if (Object.keys(regularFields).length > 0) {
              const columns = Object.keys(regularFields);
              const values = Object.values(regularFields).map((value) => {
                // Serialize arrays and objects to JSON for database storage
                if (
                  Array.isArray(value) ||
                  (typeof value === "object" &&
                    value !== null &&
                    !(value instanceof Date))
                ) {
                  return JSON.stringify(value);
                }
                return value;
              });
              const setClause = columns
                .map((col, idx) => `${col} = $${idx + 2}`)
                .join(", ");

              // For products, also update published_at when updating updated_at (if column exists)
              let timestampClause = "updated_at = NOW()";
              // Check if published_at column exists before updating it
              try {
                const columnCheck = await client.query(
                  `SELECT column_name FROM information_schema.columns 
                   WHERE table_name = $1 AND column_name = 'published_at'`,
                  [tableName]
                );
                if (columnCheck.rows.length > 0) {
                  timestampClause = "updated_at = NOW(), published_at = NOW()";
                }
              } catch (columnError) {
                console.warn(
                  `Could not check for published_at column in ${tableName}:`,
                  columnError
                );
              }

              // For products table specifically, update all records with same document_id
              if (tableName === "products") {
                await client.query(
                  `UPDATE ${tableName} SET ${setClause}, ${timestampClause} WHERE document_id = $1`,
                  [documentId, ...values]
                );
              } else {
                // For other tables, update only the first record (existing behavior)
                await client.query(
                  `UPDATE ${tableName} SET ${setClause}, ${timestampClause} WHERE id = $1`,
                  [primaryRecordId, ...values]
                );
              }
            }

            // Process components (only for the primary record to avoid duplicates)
            if (Object.keys(componentFields).length > 0) {
              await componentManager.processComponents(
                componentFields,
                tableName,
                primaryRecordId
              );
            }

            return { id: primaryRecordId, documentId, ...data };
          } catch (error) {
            console.error(`Error updating record in ${tableName}:`, error);
            throw error;
          }
        },

        /**
         * Counts records matching the given filters
         */
        async count(options = {}) {
          let query = `SELECT COUNT(*) FROM ${tableName}`;
          const params = [];
          let paramCount = 0;

          if (options.filters) {
            const conditions = [];
            for (const [field, filter] of Object.entries(options.filters)) {
              if (filter.documentId?.$eq) {
                paramCount++;
                conditions.push(`document_id = $${paramCount}`);
                params.push(filter.documentId.$eq);
              }
            }
            if (conditions.length > 0) {
              query += ` WHERE ${conditions.join(" AND ")}`;
            }
          }

          try {
            const result = await client.query(query, params);
            return parseInt(result.rows[0].count);
          } catch (error) {
            console.error(`Error counting records in ${tableName}:`, error);
            throw error;
          }
        },
      };
    },

    /**
     * Database connection wrapper for raw SQL queries
     * Used for complex operations like bulk PCF upserts
     */
    db: {
      connection: {
        async raw(query, params = []) {
          try {
            return await client.query(query, params);
          } catch (error) {
            console.error("Error executing raw query:", error);
            throw error;
          }
        },
      },
    },
  };
};

/**
 * Recursively populates components for a record based on populate configuration
 * This rebuilds the component structure from the database linking tables
 *
 * @param {Object} record - The main database record
 * @param {string} tableName - The main table name
 * @param {Object} populate - Population configuration
 * @param {Object} client - Database client
 * @param {ComponentManager} componentManager - Component manager instance
 */
async function populateComponents(
  record,
  tableName,
  populate,
  client,
  componentManager
) {
  const linkTable = `${tableName}_cmps`;

  for (const [field, populateConfig] of Object.entries(populate)) {
    try {
      // Special handling for components_component_files table
      if (tableName === "components_component_files") {
        // For components_component_files, use files_related_mph table for relations
        const fileRelationResult = await client.query(
          `SELECT f.*, frm.field FROM files f
           JOIN files_related_mph frm ON f.id = frm.file_id
           WHERE frm.related_id = $1 AND frm.related_type = 'component.file' AND frm.field = $2`,
          [record.id, field]
        );

        if (fileRelationResult.rows.length > 0) {
          const files = fileRelationResult.rows.map((row) => {
            const { field: relationField, ...fileData } = row;
            return fileData;
          });

          // Set the populated field based on whether it's a single or repeatable field
          if (files.length === 1 && !isRepeatableField(field)) {
            record[field] = files[0];
          } else {
            record[field] = files;
          }
        } else {
          console.log(
            `No file relations found for field: ${field} in components_component_files`
          );
        }
        continue; // Skip the normal _cmps processing for this table
      }

      // Normal _cmps table processing for all other tables
      const linkResult = await client.query(
        `SELECT cmp_id, component_type, "order" FROM ${linkTable} 
         WHERE entity_id = $1 AND field = $2 ORDER BY "order"`,
        [record.id, field]
      );

      if (linkResult.rows.length > 0) {
        const components = [];

        // Process each linked component
        for (const link of linkResult.rows) {
          const componentTableName = componentManager.getComponentTableName(
            link.component_type
          );

          // Fetch the component data with error handling for missing tables
          let componentResult;
          try {
            componentResult = await client.query(
              `SELECT * FROM ${componentTableName} WHERE id = $1`,
              [link.cmp_id]
            );
          } catch (tableError) {
            console.warn(
              `Component table ${componentTableName} not found, skipping component ${link.component_type}`
            );
            continue;
          }

          if (componentResult.rows.length > 0) {
            const component = {
              ...componentResult.rows[0],
              __component: link.component_type,
            };

            // Recursively populate nested components if requested
            if (typeof populateConfig === "object" && populateConfig.populate) {
              await populateComponents(
                component,
                componentTableName, // Use component table name for nested lookups
                populateConfig.populate,
                client,
                componentManager
              );
            }

            components.push(component);
          }
        }

        // Set the populated field based on whether it's a single or repeatable component
        if (components.length === 1 && !isRepeatableField(field)) {
          record[field] = components[0];
        } else {
          record[field] = components;
        }
      } else {
        console.log(`No linked components found for field: ${field}`);
      }
    } catch (error) {
      console.error(`Error populating component field ${field}:`, error);
      // Continue with other fields even if one fails
    }
  }
}

/**
 * Determines if a field is repeatable (array) based on known field names
 * This helps determine whether to return a single component or array
 */
function isRepeatableField(field) {
  const repeatableFields = [
    "otherInfoList",
    "infoList",
    "files",
    "reasonsToConsider",
    "sections",
    "items",
    "cards",
  ];
  return repeatableFields.includes(field);
}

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
  try {
    const uploadParams = {
      Bucket: process.env.AWS_BUCKET,
      Key: fileName,
      Body: fileBuffer,
      ContentType: mimeType,
      ACL: "public-read",
    };

    await mediaS3Client.upload(uploadParams).promise();
    const url = `${
      process.env.AWS_S3_BASE_URL ||
      "https://gx-dev-4xdg1uun.s3.ap-southeast-2.amazonaws.com"
    }/${fileName}`;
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
 * PROCESSING FUNCTIONS
 * Each function handles a specific type of financial data from S3
 */

/**
 * Processes portfolio metrics data and updates product fund overview
 * Updates the "Portfolio Characteristics" info card with latest metrics
 *
 * @param {Object} metrics - Single metrics record from CSV
 * @param {Object} doc - Daily import document record
 * @param {Object} strapi - Mock Strapi instance
 */
const processMetrics = async (metrics, doc, strapi) => {
  try {
    if (!metrics) {
      throw new Error("No metrics found");
    }

    // Extract product ticker from file path
    // Path format: .../metrics/YYYYMMDD/TICKER_metrics.csv
    const ticker =
      doc.file.split("/").length >= 5
        ? doc.file.split("/")[4].split("_").length > 0
          ? doc.file.split("/")[4].split("_")[0]
          : null
        : null;

    if (!ticker) {
      throw new Error("Unable to extract ticker from file name");
    }

    const date = getDateFromFileName(doc.file);
    console.log(`Processing metrics for ${ticker} dated ${date}`);

    // Find the product with component population
    const product = await strapi.documents("api::product.product").findFirst({
      filters: { ticker: { $eqi: ticker } },
      populate: {
        fundOverview: {
          populate: {
            fundInfo: { populate: "*" },
            fundNav: { populate: "*" },
            fundDistribution: { populate: "*" },
            otherInfoList: {
              populate: { infoList: { populate: "*" } },
            },
          },
        },
      },
    });

    if (!product) {
      throw new Error(
        `No corresponding product was found for ticker: ${ticker}`
      );
    }

    // Find existing portfolio characteristics info card
    const portfolioCharacteristics = product.fundOverview?.otherInfoList?.find(
      (x) =>
        x.internalId === "portfolio-characteristics" ||
        x.heading === "Portfolio Characteristics"
    );

    // Create or update the info card
    const newInfoCard = !portfolioCharacteristics
      ? {
          __component: "component.info-list-card",
          internalId: "portfolio-characteristics",
          heading: "Portfolio Characteristics",
          infoList: [],
        }
      : Object.assign(
          { __component: "component.info-list-card" },
          portfolioCharacteristics
        );

    // Update the data date
    newInfoCard.subHeading =
      "Data as of " +
      (date
        ? date.toLocaleDateString("en-AU", {
            day: "numeric",
            month: "short",
            year: "numeric",
          })
        : new Date().toLocaleDateString("en-AU", {
            day: "numeric",
            month: "short",
            year: "numeric",
          }));

    // Update existing metrics and remove obsolete ones
    if (newInfoCard.infoList) {
      for (const info of newInfoCard.infoList) {
        const metric = Object.keys(metrics).find((x) => x === info.label);
        if (metric) {
          info.textValue = metrics[metric].toString();
        }
      }
      // Remove metrics that no longer exist in the data
      newInfoCard.infoList = newInfoCard.infoList.filter(
        (info) =>
          Object.keys(metrics).includes(info.label) ||
          info.label.toLowerCase() === "date"
      );
    } else {
      newInfoCard.infoList = [];
    }

    // Add new metrics from the CSV
    for (const metric of Object.keys(metrics)) {
      const info = newInfoCard.infoList.find((x) => x.label === metric);
      if (!info && metric.toLowerCase() !== "date") {
        newInfoCard.infoList.push({
          __component: "component.info-list-item",
          label: metric,
          valueType: "Text",
          textValue: metrics[metric].toString(),
        });
      }
    }

    // Update the product's fund overview
    const updatedFundOverview = {
      __component: "section.fund-overview",
      ...(product.fundOverview || {}),
      otherInfoList: [
        ...(product.fundOverview?.otherInfoList || []).filter(
          (x) =>
            x.internalId !== "portfolio-characteristics" &&
            x.heading !== "Portfolio Characteristics"
        ),
        newInfoCard,
      ],
    };

    await strapi.documents("api::product.product").update({
      documentId: product.documentId,
      data: { fundOverview: updatedFundOverview },
    });

    console.log(`Successfully processed metrics for ${ticker}`);
  } catch (e) {
    console.error("Error in processMetrics:", e);
    await strapi.documents("api::daily-import.daily-import").update({
      documentId: doc.documentId,
      data: { notes: e.toString(), processed: false },
    });
  }
};

/**
 * Processes distribution data and updates product distribution records
 * Handles distribution announcements, ex-dates, and payment information
 * Uses linking tables for product relationships
 */
const processDistribution = async (records, doc, strapi) => {
  try {
    for (const record of records) {
      if (!record.fundid) continue;

      const product = await strapi.documents("api::product.product").findFirst({
        filters: { ticker: { $eqi: record.fundid } },
      });

      if (!product) continue;

      const distributionData = {
        announce_date: parseAsDate(record.announcedate),
        ex_date: parseAsDate(record.exdate),
        record_date: parseAsDate(record.recorddate),
        pay_date: parseAsDate(record.paydate),
        net_amount: safeParseFloat(record.netamount),
        franking_level: safeParseFloat(record.frankinglevel),
        type: record.type,
      };

      // Check if distribution record already exists
      const existingDistribution = await strapi.client.query(
        `SELECT pd.* FROM product_distributions pd
         JOIN product_distributions_product_lnk pdpl ON pd.id = pdpl.product_distribution_id
         WHERE pdpl.product_id = $1 AND pd.announce_date = $2`,
        [product.id, parseAsDate(record.announcedate)]
      );

      if (existingDistribution.rows.length > 0) {
        // Update existing distribution
        const distributionId = existingDistribution.rows[0].id;
        const columns = Object.keys(distributionData);
        const values = Object.values(distributionData);
        const setClause = columns
          .map((col, idx) => `${col} = $${idx + 2}`)
          .join(", ");

        await strapi.client.query(
          `UPDATE product_distributions SET ${setClause}, updated_at = NOW() WHERE id = $1`,
          [distributionId, ...values]
        );
      } else {
        // Create new distribution record
        const documentId = strapi.componentManager.generateUuid();
        const columns = Object.keys(distributionData);
        const values = Object.values(distributionData);
        const placeholders = columns.map((_, idx) => `$${idx + 2}`).join(", ");

        const insertResult = await strapi.client.query(
          `INSERT INTO product_distributions (document_id, ${columns.join(
            ", "
          )}, created_at, updated_at) 
           VALUES ($1, ${placeholders}, NOW(), NOW()) RETURNING id`,
          [documentId, ...values]
        );

        const distributionId = insertResult.rows[0].id;

        // Create linking record
        await strapi.client.query(
          `INSERT INTO product_distributions_product_lnk (product_distribution_id, product_id) VALUES ($1, $2)`,
          [distributionId, product.id]
        );
      }
    }

    await strapi.documents("api::daily-import.daily-import").update({
      documentId: doc.documentId,
      data: { processed: true },
    });
  } catch (e) {
    console.error("Error in processDistribution:", e);
    await strapi.documents("api::daily-import.daily-import").update({
      documentId: doc.documentId,
      data: { notes: e.toString(), processed: false },
    });
  }
};

/**
 * Processes daily fund timeseries data (NAV, AUM, units)
 * Updates product daily timeseries records with linking tables
 */
const processFund = async (records, doc, strapi) => {
  try {
    for (const record of records) {
      if (!record.fundid) continue;
      const product = await strapi.documents("api::product.product").findFirst({
        filters: { ticker: { $eqi: record.fundid } },
      });

      if (!product) continue;

      const timeseriesData = {
        valuation_date: parseAsDate(record.valuationdate),
        aum: safeParseFloat(record.fundaum),
        nav: safeParseFloat(record.fundnav),
        units: safeParseInt(record.fundunits),
      };

      // Check if timeseries record already exists
      const existingTimeseries = await strapi.client.query(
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

        await strapi.client.query(
          `UPDATE product_daily_timeserieses SET ${setClause}, updated_at = NOW() WHERE id = $1`,
          [timeseriesId, ...values]
        );
      } else {
        // Create new timeseries record
        const documentId = strapi.componentManager.generateUuid();
        const columns = Object.keys(timeseriesData);
        const values = Object.values(timeseriesData);
        const placeholders = columns.map((_, idx) => `$${idx + 2}`).join(", ");

        const insertResult = await strapi.client.query(
          `INSERT INTO product_daily_timeserieses (document_id, ${columns.join(
            ", "
          )}, created_at, updated_at) 
           VALUES ($1, ${placeholders}, NOW(), NOW()) RETURNING id`,
          [documentId, ...values]
        );

        const timeseriesId = insertResult.rows[0].id;

        // Create linking record
        await strapi.client.query(
          `INSERT INTO product_daily_timeserieses_product_lnk (product_daily_timeseries_id, product_id) VALUES ($1, $2)`,
          [timeseriesId, product.id]
        );
      }
    }

    await strapi.documents("api::daily-import.daily-import").update({
      documentId: doc.documentId,
      data: { processed: true },
    });
  } catch (e) {
    console.error("Error in processFund:", e);
    await strapi.documents("api::daily-import.daily-import").update({
      documentId: doc.documentId,
      data: { notes: e.toString(), processed: false },
    });
  }
};

/**
 * Processes fund performance data across multiple time periods
 * Handles performance metrics with tracking error and total return data
 */
const processPerformance = async (records, doc, strapi) => {
  try {
    for (const record of records) {
      if (!record.fundid) continue;

      const product = await strapi.documents("api::product.product").findFirst({
        filters: { ticker: { $eqi: record.fundid } },
      });

      if (!product) continue;

      const performanceData = {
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
      };

      // Check if performance record already exists
      const existingPerformance = await strapi.client.query(
        `SELECT pp.* FROM product_performances pp
         JOIN product_performances_product_lnk pppl ON pp.id = pppl.product_performance_id
         WHERE pppl.product_id = $1 AND pp.as_of_date = $2`,
        [product.id, parseAsDate(record["as_of_date"])]
      );

      if (existingPerformance.rows.length > 0) {
        // Update existing performance
        const performanceId = existingPerformance.rows[0].id;
        const columns = Object.keys(performanceData);
        const values = Object.values(performanceData);
        const setClause = columns
          .map((col, idx) => `${col} = $${idx + 2}`)
          .join(", ");

        await strapi.client.query(
          `UPDATE product_performances SET ${setClause}, updated_at = NOW() WHERE id = $1`,
          [performanceId, ...values]
        );
      } else {
        // Create new performance record
        const documentId = strapi.componentManager.generateUuid();
        const columns = Object.keys(performanceData);
        const values = Object.values(performanceData);
        const placeholders = columns.map((_, idx) => `$${idx + 2}`).join(", ");

        const insertResult = await strapi.client.query(
          `INSERT INTO product_performances (document_id, ${columns.join(
            ", "
          )}, created_at, updated_at) 
           VALUES ($1, ${placeholders}, NOW(), NOW()) RETURNING id`,
          [documentId, ...values]
        );

        const performanceId = insertResult.rows[0].id;

        // Create linking record
        await strapi.client.query(
          `INSERT INTO product_performances_product_lnk (product_performance_id, product_id) VALUES ($1, $2)`,
          [performanceId, product.id]
        );
      }
    }

    await strapi.documents("api::daily-import.daily-import").update({
      documentId: doc.documentId,
      data: { processed: true },
    });
  } catch (e) {
    console.error("Error in processPerformance:", e);
    await strapi.documents("api::daily-import.daily-import").update({
      documentId: doc.documentId,
      data: { notes: e.toString(), processed: false },
    });
  }
};

/**
 * Processes portfolio leverage/exposure data
 * Updates the "Exposure" info card in fund overview
 */
const processLeverage = async (records, doc, strapi) => {
  try {
    const date = getDateFromFileName(doc.file);

    for (const record of records) {
      if (!record.fundid) continue;

      const product = await strapi.documents("api::product.product").findFirst({
        filters: { ticker: { $eqi: record.fundid } },
        populate: {
          fundOverview: {
            populate: {
              fundInfo: { populate: "*" },
              fundNav: { populate: "*" },
              fundDistribution: { populate: "*" },
              otherInfoList: {
                populate: { infoList: { populate: "*" } },
              },
            },
          },
        },
      });

      if (!product) continue;

      const exposure = product.fundOverview?.otherInfoList?.find(
        (x) => x.internalId === "exposure" || x.heading === "Exposure"
      );

      const newInfoCard = !exposure
        ? {
            __component: "component.info-list-card",
            internalId: "exposure",
            heading: "Exposure",
            infoList: [],
          }
        : Object.assign({ __component: "component.info-list-card" }, exposure);

      newInfoCard.subHeading =
        "Data as of " +
        (date
          ? date.toLocaleDateString("en-AU", {
              day: "numeric",
              month: "short",
              year: "numeric",
            })
          : new Date().toLocaleDateString("en-AU", {
              day: "numeric",
              month: "short",
              year: "numeric",
            }));

      const exposureInfoList = newInfoCard.infoList?.find(
        (x) =>
          x.label === "Current Portfolio Exposure" ||
          x.internalId === "current-portfolio-exposure"
      );

      if (exposureInfoList) {
        exposureInfoList.textValue =
          (parseFloat(record["exposure"]) * 100).toFixed(2) + "%";
      } else {
        if (!newInfoCard.infoList) newInfoCard.infoList = [];
        newInfoCard.infoList.push({
          __component: "component.info-list-item",
          label: "Current Portfolio Exposure",
          valueType: "Text",
          textValue: (parseFloat(record["exposure"]) * 100).toFixed(2) + "%",
        });
      }

      const updatedFundOverview = {
        __component: "section.fund-overview",
        ...(product.fundOverview || {}),
        otherInfoList: [
          ...(product.fundOverview?.otherInfoList || []).filter(
            (x) => x.internalId !== "exposure" && x.heading !== "Exposure"
          ),
          newInfoCard,
        ],
      };

      await strapi.documents("api::product.product").update({
        documentId: product.documentId,
        data: { fundOverview: updatedFundOverview },
      });
    }

    await strapi.documents("api::daily-import.daily-import").update({
      documentId: doc.documentId,
      data: { processed: true },
    });
  } catch (e) {
    console.error("Error in processLeverage:", e);
    await strapi.documents("api::daily-import.daily-import").update({
      documentId: doc.documentId,
      data: { notes: e.toString(), processed: false },
    });
  }
};

/**
 * Processes gold product bar list files
 * Updates fund downloads component with latest bar list
 */
const processMetal = async (records, doc, uploadedFile, strapi) => {
  try {
    let goldProduct;
    if (doc.file.toLowerCase().includes("gxis")) {
      goldProduct = await strapi.documents("api::product.product").findFirst({
        filters: { ticker: { $eqi: "GHLD" } },
        populate: { documents: { populate: { files: { populate: "*" } } } },
      });
    } else {
      goldProduct = await strapi.documents("api::product.product").findFirst({
        filters: { ticker: { $eqi: "GXLD" } },
        populate: { documents: { populate: { files: { populate: "*" } } } },
      });
    }

    if (!goldProduct) {
      throw new Error("No gold product found");
    }

    const newDocuments = goldProduct.documents
      ? Object.assign(
          { __component: "component.fund-downloads" },
          goldProduct.documents
        )
      : {
          __component: "component.fund-downloads",
          showExpandButton: false,
          itemsBeforeExpand: 10,
          files: [],
        };

    const goldFile = newDocuments.files?.find((x) => x.name === "Bar List");

    if (!goldFile) {
      if (!newDocuments.files) newDocuments.files = [];
      newDocuments.files.push({
        __component: "component.file",
        name: "Bar List",
        date: new Date(),
        url: uploadedFile,
      });
    } else {
      goldFile.date = new Date();
      goldFile.url = uploadedFile;
    }

    await strapi.documents("api::product.product").update({
      documentId: goldProduct.documentId,
      data: { documents: newDocuments },
    });

    await strapi.documents("api::daily-import.daily-import").update({
      documentId: doc.documentId,
      data: { processed: true },
    });
  } catch (e) {
    console.error("Error in processMetal:", e);
    await strapi.documents("api::daily-import.daily-import").update({
      documentId: doc.documentId,
      data: { notes: e.toString(), processed: false },
    });
  }
};

/**
 * Processes metal products bar list files
 * Updates multiple metal products with latest bar list
 */
const processMsal = async (records, doc, uploadedFile, strapi) => {
  try {
    const metalTickers = ["GOLD", "ETPMAG", "ETPMPD", "ETPMPM", "ETPMPT"];

    for (const ticker of metalTickers) {
      const product = await strapi.documents("api::product.product").findFirst({
        filters: { ticker: { $eqi: ticker } },
        populate: { documents: { populate: { files: { populate: "*" } } } },
      });

      if (!product) continue;

      const newDocuments = product.documents
        ? Object.assign(
            { __component: "component.fund-downloads" },
            product.documents
          )
        : {
            __component: "component.fund-downloads",
            showExpandButton: false,
            itemsBeforeExpand: 10,
            files: [],
          };

      const barListFile = newDocuments.files?.find(
        (x) => x.name === "Bar List"
      );

      if (!barListFile) {
        if (!newDocuments.files) newDocuments.files = [];
        newDocuments.files.push({
          __component: "component.file",
          name: "Bar List",
          date: new Date(),
          url: uploadedFile,
        });
      } else {
        barListFile.date = new Date();
        barListFile.url = uploadedFile;
      }

      await strapi.documents("api::product.product").update({
        documentId: product.documentId,
        data: { documents: newDocuments },
      });
    }

    await strapi.documents("api::daily-import.daily-import").update({
      documentId: doc.documentId,
      data: { processed: true },
    });
  } catch (e) {
    console.error("Error in processMsal:", e);
    await strapi.documents("api::daily-import.daily-import").update({
      documentId: doc.documentId,
      data: { notes: e.toString(), processed: false },
    });
  }
};

/**
 * Processes Portfolio Composition Files (PCF)
 * Handles complex bulk upsert operations and crypto coin entitlements
 */
const processPcf = async (records, doc, uploadedFile, strapi) => {
  try {
    const ticker = doc.file.split("/")[4].split("_")[1];
    if (!ticker) {
      throw new Error("Unable to extract ticker from file name");
    }

    const product = await strapi.documents("api::product.product").findFirst({
      filters: { ticker: { $eqi: ticker } },
      ...(ticker.toLowerCase() === "ebtc" || ticker.toLowerCase() === "eeth"
        ? {
            populate: {
              fundOverview: {
                populate: {
                  fundInfo: { populate: "*" },
                  fundNav: { populate: "*" },
                  fundDistribution: { populate: "*" },
                  otherInfoList: {
                    populate: { infoList: { populate: "*" } },
                  },
                },
              },
            },
          }
        : {}),
    });

    if (!product) {
      throw new Error("No product found");
    }

    if (doc.file.endsWith(".csv")) {
      // Convert records to PCF data format and perform bulk upsert
      const pcfDataArray = records.map((record) => ({
        date: getDateFromFileName(doc.file),
        name: record["Component Name"],
        isin: record["ISIN"],
        sedol: record["SEDOL"] || null,
        bloomberg_ticker: record["Bloomberg Ticker"] || null,
        num_shares: safeParseFloat(record["Number of Shares"]),
        local_ccy: record["Local CCY"] || null,
        local_ccy_price: safeParseFloat(record["Local CCY Price"]),
        market_value_base_ccy: safeParseInt(record["Market Value (Base CCY)"]),
        weight: safeParseFloat(record["Weight"]),
        sector: record["Sector"] || null,
        country_region: record["Country"] || record["Country/Region"] || null,
        issuer: record["Issuer"] || null,
        num_contracts: safeParseInt(record["Number of Contracts"]),
        notional_value_base_ccy: safeParseFloat(
          record["Notional Value (Base CCY)"]
        ),
        multiplier: safeParseInt(record["Multiplier"]),
        security_type: record["Security Type"] || null,
        num_contracts_amount: safeParseFloat(
          record["Number of Contracts/Amount"]
        ),
      }));

      // Complex bulk upsert query with linking tables
      const query = `
        WITH existing_pcfs AS (
          SELECT pp.id, pp.date, pp.name
          FROM product_pcfs pp
          JOIN product_pcfs_product_lnk ppl ON pp.id = ppl.product_pcf_id
          WHERE ppl.product_id = ${product.id}
        ),
        inserted_pcfs AS (
          INSERT INTO product_pcfs (
            document_id, date, name, isin, sedol, bloomberg_ticker, num_shares, 
            local_ccy, local_ccy_price, market_value_base_ccy, weight, 
            sector, country_region, issuer, num_contracts, 
            notional_value_base_ccy, multiplier, security_type, 
            num_contracts_amount, created_at, updated_at
          )
          SELECT 
            gen_random_uuid(), x.date, x.name, x.isin, x.sedol, x.bloomberg_ticker, x.num_shares,
            x.local_ccy, x.local_ccy_price, x.market_value_base_ccy, x.weight,
            x.sector, x.country_region, x.issuer, x.num_contracts,
            x.notional_value_base_ccy, x.multiplier, x.security_type,
            x.num_contracts_amount, NOW(), NOW()
          FROM jsonb_to_recordset('${JSON.stringify(pcfDataArray).replace(
            /'/g,
            "''"
          )}') AS x(
            date timestamp,
            name text,
            isin text,
            sedol text,
            bloomberg_ticker text,
            num_shares float,
            local_ccy text,
            local_ccy_price float,
            market_value_base_ccy integer,
            weight float,
            sector text,
            country_region text,
            issuer text,
            num_contracts integer,
            notional_value_base_ccy float,
            multiplier integer,
            security_type text,
            num_contracts_amount float
          )
          WHERE NOT EXISTS (
            SELECT 1 FROM existing_pcfs ep 
            WHERE ep.date = x.date AND ep.name = x.name
          )
          RETURNING id, date, name
        ),
        updated_pcfs AS (
          UPDATE product_pcfs pp
          SET
            isin = x.isin,
            sedol = x.sedol,
            bloomberg_ticker = x.bloomberg_ticker,
            num_shares = x.num_shares,
            local_ccy = x.local_ccy,
            local_ccy_price = x.local_ccy_price,
            market_value_base_ccy = x.market_value_base_ccy,
            weight = x.weight,
            sector = x.sector,
            country_region = x.country_region,
            issuer = x.issuer,
            num_contracts = x.num_contracts,
            notional_value_base_ccy = x.notional_value_base_ccy,
            multiplier = x.multiplier,
            security_type = x.security_type,
            num_contracts_amount = x.num_contracts_amount,
            updated_at = NOW()
          FROM jsonb_to_recordset('${JSON.stringify(pcfDataArray).replace(
            /'/g,
            "''"
          )}') AS x(
            date timestamp,
            name text,
            isin text,
            sedol text,
            bloomberg_ticker text,
            num_shares float,
            local_ccy text,
            local_ccy_price float,
            market_value_base_ccy integer,
            weight float,
            sector text,
            country_region text,
            issuer text,
            num_contracts integer,
            notional_value_base_ccy float,
            multiplier integer,
            security_type text,
            num_contracts_amount float
          )
          WHERE pp.id IN (SELECT id FROM existing_pcfs)
            AND pp.date = x.date 
            AND pp.name = x.name
          RETURNING id
        )
        INSERT INTO product_pcfs_product_lnk (product_pcf_id, product_id)
        SELECT id, ${product.id}
        FROM (
          SELECT id FROM inserted_pcfs
          UNION
          SELECT id FROM updated_pcfs
        ) combined_pcfs
        ON CONFLICT (product_pcf_id, product_id) DO NOTHING
      `;

      await strapi.db.connection.raw(query);

      // Add note about bulk upsert completion
      await strapi.documents("api::daily-import.daily-import").update({
        documentId: doc.documentId,
        data: { notes: `Bulk upsert of ${records.length} records completed` },
      });
    } else {
      // Handle crypto coin entitlements for EBTC/EETH
      if (ticker.toLowerCase() === "ebtc" || ticker.toLowerCase() === "eeth") {
        const coin = product.fundOverview?.otherInfoList?.find(
          (x) =>
            x.internalId === "coin-entitlement" ||
            x.heading === "Coin Entitlement"
        );

        const newInfoCard = !coin
          ? {
              __component: "component.info-list-card",
              internalId: "coin-entitlement",
              heading: "Coin Entitlement",
              infoList: [],
            }
          : Object.assign({ __component: "component.info-list-card" }, coin);

        if (ticker.toLowerCase() === "ebtc") {
          const record = records.find((x) => Object.values(x).includes("BTC"));
          newInfoCard.infoList = [
            {
              __component: "component.info-list-item",
              label: "BTC",
              valueType: "Text",
              textValue: safeParseFloat(record["__EMPTY_8"]).toFixed(8),
            },
            {
              __component: "component.info-list-item",
              label: "PCF",
              valueType: "Link",
              linkValue: {
                __component: "component.link",
                url: uploadedFile,
                label: "Download",
                type: "External",
              },
            },
          ];
        } else if (ticker.toLowerCase() === "eeth") {
          const record = records.find((x) => Object.values(x).includes("ETH"));
          newInfoCard.infoList = [
            {
              __component: "component.info-list-item",
              label: "ETH",
              valueType: "Text",
              textValue: safeParseFloat(record["__EMPTY_8"]).toFixed(8),
            },
            {
              __component: "component.info-list-item",
              label: "PCF",
              valueType: "Link",
              linkValue: {
                __component: "component.link",
                url: uploadedFile,
                label: "Download",
                type: "External",
              },
            },
          ];
        }

        if (newInfoCard.infoList.length > 0) {
          const updatedFundOverview = {
            __component: "section.fund-overview",
            ...(product.fundOverview || {}),
            otherInfoList: [
              ...(product.fundOverview?.otherInfoList || []).filter(
                (x) =>
                  x.internalId !== "coin-entitlement" &&
                  x.heading !== "Coin Entitlement"
              ),
              newInfoCard,
            ],
          };

          await strapi.documents("api::product.product").update({
            documentId: product.documentId,
            data: { fundOverview: updatedFundOverview, pcf: uploadedFile },
          });
        }
      }
    }

    await strapi.documents("api::product.product").update({
      documentId: product.documentId,
      data: { pcf: uploadedFile },
    });

    await strapi.documents("api::daily-import.daily-import").update({
      documentId: doc.documentId,
      data: { processed: true },
    });
  } catch (e) {
    console.error("Error in processPcf:", e);
    await strapi.documents("api::daily-import.daily-import").update({
      documentId: doc.documentId,
      data: { notes: e.toString(), processed: false },
    });
  }
};

/**
 * Processes NAV history files
 * Updates fund NAV component with history file link
 */
const processNavHistory = async (records, doc, uploadedFile, strapi) => {
  try {
    const ticker = doc.file.split("/")[4].split("_")[0];
    if (!ticker) {
      throw new Error("Unable to extract ticker from file name");
    }

    const product = await strapi.documents("api::product.product").findFirst({
      filters: { ticker: { $eqi: ticker } },
      populate: {
        fundOverview: {
          populate: {
            fundInfo: { populate: "*" },
            fundNav: { populate: "*" },
            fundDistribution: { populate: "*" },
            otherInfoList: {
              populate: { infoList: { populate: "*" } },
            },
          },
        },
      },
    });

    if (!product) {
      throw new Error("No product found");
    }

    const fundNav = product.fundOverview?.fundNav
      ? product.fundOverview.fundNav
      : { __component: "component.fund-nav" };

    fundNav.navHistoryLink = uploadedFile;

    const updatedFundOverview = {
      __component: "section.fund-overview",
      ...(product.fundOverview || {}),
      fundNav: fundNav,
    };

    await strapi.documents("api::product.product").update({
      documentId: product.documentId,
      data: { fundOverview: updatedFundOverview },
    });

    await strapi.documents("api::daily-import.daily-import").update({
      documentId: doc.documentId,
      data: { processed: true },
    });
  } catch (e) {
    console.error("Error in processNavHistory:", e);
    await strapi.documents("api::daily-import.daily-import").update({
      documentId: doc.documentId,
      data: { notes: e.toString(), processed: false },
    });
  }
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
 * Main Lambda handler function
 * Establishes database connection and processes all data types
 */
exports.handler = async (event) => {
  const pool = getDbPool();
  let client;

  try {
    client = await pool.connect();
    await client.query("SELECT 1");
    console.log("Database connection successful");

    const strapi = createMockStrapi(client);
    await getS3CSVFiles(strapi);

    return {
      statusCode: 200,
      body: JSON.stringify({
        message: "Price data import completed successfully",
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
/**
 * Processes all S3 folder types sequentially
 */
const getS3CSVFiles = async (strapi) => {
  await readFilesFromS3(FolderPath.METRICS, strapi);
  await readFilesFromS3(FolderPath.DISTRIBUTION, strapi);
  await readFilesFromS3(FolderPath.NAV_TIMESERIES, strapi);
  await readFilesFromS3(FolderPath.NAV_HISTORY, strapi);
  await readFilesFromS3(FolderPath.PERFORMANCE, strapi);
  await readFilesFromS3(FolderPath.LEVERAGE, strapi);
  await readFilesFromS3(FolderPath.METAL, strapi);
  await readFilesFromS3(FolderPath.MSAL, strapi);
  await readFilesFromS3(FolderPath.PCF, strapi);
};

/**
 * Reads and processes files from a specific S3 prefix
 * Handles file listing, grouping, and processing logic
 */
const readFilesFromS3 = async (prefix, strapi) => {
  try {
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

    // Create or update file list record
    let listRecord = await strapi
      .documents("api::daily-import.daily-import")
      .findFirst({
        filters: {
          type: { $eq: type },
          date: {
            $gte: new Date(new Date().setHours(0, 0, 0, 0)),
            $lt: new Date(new Date().setHours(24, 0, 0, 0)),
          },
          file: { $eq: null },
        },
      });

    if (!listRecord) {
      listRecord = await strapi
        .documents("api::daily-import.daily-import")
        .create({
          data: {
            type: type,
            date: new Date(),
            notes: "File list",
            data: allContents
              .sort(
                (a, b) => a.LastModified.getTime() - b.LastModified.getTime()
              )
              .map((obj) => obj.Key)
              .filter(Boolean),
            processed: false,
          },
        });
    } else {
      listRecord = await strapi
        .documents("api::daily-import.daily-import")
        .update({
          documentId: listRecord.documentId,
          data: {
            date: new Date(),
            data: allContents
              .sort(
                (a, b) => a.LastModified.getTime() - b.LastModified.getTime()
              )
              .map((obj) => obj.Key)
              .filter(Boolean),
          },
        });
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
      await processFolder(secondLatestFolder, allContents, type, strapi);
    }

    if (latestFolder) {
      console.log("Processing latest folder:", latestFolder);
      await processFolder(latestFolder, allContents, type, strapi);
    }
  } catch (err) {
    console.error("Error listing objects", err);
  }
};

/**
 * Processes all files in a specific date folder
 * Handles file grouping, deduplication, and processing dispatch
 */
const processFolder = async (folder, allContents, type, strapi) => {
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

  if (type !== "pcf" && type !== "nav") {
    // Process regular data files
    for (const file of csvFiles) {
      console.log("Processing file:", file.Key);

      let dataRecord = await strapi
        .documents("api::daily-import.daily-import")
        .findFirst({
          filters: { file: { $eqi: file.Key } },
        });

      if (!dataRecord || !dataRecord.processed) {
        if (!dataRecord) {
          dataRecord = await strapi
            .documents("api::daily-import.daily-import")
            .create({
              data: {
                file: file.Key,
                type: type,
                date: new Date(),
              },
            });
        }

        const { records, uploadedFile } = await downloadCsv(
          file.Key,
          dataRecord,
          type === "gxmetals" || type === "msal"
        );

        await strapi.documents("api::daily-import.daily-import").update({
          documentId: dataRecord.documentId,
          data: {
            notes: records.length === 0 ? "No records found in csv" : null,
            data: JSON.parse(JSON.stringify(records, null, 2)),
          },
        });

        // Dispatch to appropriate processor
        if (type === "metrics") {
          await processMetrics(records[0], dataRecord, strapi);
        } else if (type === "distribution") {
          await processDistribution(records, dataRecord, strapi);
        } else if (type === "fund") {
          await processFund(records, dataRecord, strapi);
        } else if (type === "performance") {
          await processPerformance(records, dataRecord, strapi);
        } else if (type === "leverage") {
          await processLeverage(records, dataRecord, strapi);
        } else if (type === "gxmetals") {
          await processMetal(records, dataRecord, uploadedFile, strapi);
        } else if (type === "msal") {
          await processMsal(records, dataRecord, uploadedFile, strapi);
        }
      }

      // Rate limiting to avoid overwhelming the database
      await new Promise((resolve) => setTimeout(resolve, 5000));
    }
  } else {
    // Process PCF and NAV files (require both CSV and XLSX)
    for (const [key, value] of Object.entries(fileGroups)) {
      const csvFile = value.find((file) => file.Key.endsWith(".csv"));
      const xlsxFile = value.find((file) => file.Key.endsWith(".xlsx"));
      const file = csvFile || xlsxFile;

      if (!file) {
        console.log("No file found for group:", key);
        continue;
      }

      let dataRecord = await strapi
        .documents("api::daily-import.daily-import")
        .findFirst({
          filters: { file: { $eqi: file.Key } },
        });

      if (!dataRecord || !dataRecord.processed) {
        if (!dataRecord) {
          dataRecord = await strapi
            .documents("api::daily-import.daily-import")
            .create({
              data: {
                file: file.Key,
                type: type,
                date: new Date(),
              },
            });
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

        await strapi.documents("api::daily-import.daily-import").update({
          documentId: dataRecord.documentId,
          data: {
            notes: records.length === 0 ? "No records found in csv" : null,
            data: JSON.parse(JSON.stringify(records, null, 2)),
          },
        });

        if (type === "pcf") {
          await processPcf(records, dataRecord, uploadedFile, strapi);
        } else if (type === "nav") {
          await processNavHistory(records, dataRecord, uploadedFile, strapi);
        }
      }

      await new Promise((resolve) => setTimeout(resolve, 5000));
    }
  }
};
