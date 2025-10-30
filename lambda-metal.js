const { getDbPool, createDbConnection, readFilesFromS3 } = require("./shared");

// S3 folder path for gxmetals data
const METAL_FOLDER_PATH = "gxaustralia/inbound/gxmetals/";

/**
 * Processes gold product bar list files
 * Updates fund downloads component with latest bar list
 *
 * @param {Array} records - Records from CSV
 * @param {Object} doc - Daily import document record
 * @param {String} uploadedFile - Uploaded file URL
 * @param {Object} db - Database connection
 */
const processMetal = async (records, doc, uploadedFile, db) => {
  let transaction;
  try {
    await db.query("BEGIN");
    transaction = true;

    let goldProducts;
    if (doc.file.toLowerCase().includes("gxis")) {
      goldProducts = (
        await db.query(`SELECT * FROM products WHERE ticker = $1`, ["GHLD"])
      ).rows;
    } else {
      goldProducts = (
        await db.query(`SELECT * FROM products WHERE ticker = $1`, ["GXLD"])
      ).rows;
    }

    if (!goldProducts || goldProducts.length === 0) {
      throw new Error("No gold product found");
    }

    const fundDownloads = (
      await db.query(
        `SELECT
          p.id as product_id,
          p.ticker,
          json_build_object(
            'id', ccfd.id,
            'show_expand_button', ccfd.show_expand_button,
            'items_before_expand', ccfd.items_before_expand,
            'files', COALESCE(files.files_json, '[]'::json)
          ) AS documents
        FROM products p
        LEFT JOIN LATERAL (
          SELECT ccfd.id, ccfd.show_expand_button, ccfd.items_before_expand
          FROM products_cmps pc
          JOIN components_component_fund_downloads ccfd ON pc.cmp_id = ccfd.id
          WHERE pc.entity_id = p.id
            AND pc.component_type = 'component.fund-downloads'
            AND pc.field = 'documents'
          LIMIT 1
        ) ccfd ON true
        LEFT JOIN LATERAL (
          SELECT json_agg(json_build_object(
            'id', ccf.id,
            'name', ccf.name,
            'date', ccf.date,
            'url', ccf.url
          ) ORDER BY ccfdc.order) AS files_json
          FROM components_component_fund_downloads_cmps ccfdc
          JOIN components_component_files ccf ON ccfdc.cmp_id = ccf.id
          WHERE ccfdc.entity_id = ccfd.id
            AND ccfdc.component_type = 'component.file'
        ) files ON true
        WHERE p.id = ANY($1::integer[])
        ORDER BY p.id;
        `,
        [goldProducts.map((x) => x.id)]
      )
    ).rows;

    const missingFundDownloads = fundDownloads.filter((x) => !x.documents);
    if (missingFundDownloads.length > 0) {
      console.log("missing fund downloads", missingFundDownloads);
      const inserted = await db.query(
        `
          INSERT INTO components_component_fund_downloads (show_expand_button, items_before_expand)
          SELECT false, 10 FROM generate_series(1, $1)
          RETURNING id
        `,
        [missingFundDownloads.length]
      );
      console.log("inserted fund downloads", inserted);
      // add the fund download to the product
      await db.query(
        `INSERT INTO products_cmps (entity_id, component_type, field, cmp_id)
        SELECT * FROM UNNEST($1::integer[], $2::text[], $3::text[], $4::integer[])`,
        [
          missingFundDownloads.map((x) => x.product_id),
          missingFundDownloads.map(() => "component.fund-downloads"),
          missingFundDownloads.map(() => "documents"),
          inserted.rows.map((x) => x.id),
        ]
      );

      // map the fund download to the product
      missingFundDownloads.forEach((row, i) => {
        row.documents = inserted.rows[i];
        row.documents.files = [];
      });
    }

    const insertedFiles = [];
    const updatedFiles = [];

    for (const fundDownload of fundDownloads) {
      const goldFile = fundDownload.documents.files.find(
        (x) => x.name === "Bar List"
      );

      if (!goldFile) {
        insertedFiles.push({
          name: "Bar List",
          date: new Date(),
          url: uploadedFile,
          entityId: fundDownload.documents.id,
        });
      } else {
        updatedFiles.push({
          id: goldFile.id,
          date: new Date(),
          url: uploadedFile,
        });
      }
    }

    if (insertedFiles.length > 0) {
      const inserted = await db.query(
        `INSERT INTO components_component_files (name, date, url)
        SELECT * FROM UNNEST($1::text[], $2::timestamp[], $3::text[])
        RETURNING id
        `,
        [
          insertedFiles.map((x) => x.name),
          insertedFiles.map((x) => x.date),
          insertedFiles.map((x) => x.url),
        ]
      );
      // add the file to the fund download
      await db.query(
        `INSERT INTO components_component_fund_downloads_cmps (entity_id, component_type, field, cmp_id)
        SELECT * FROM UNNEST($1::integer[], $2::text[], $3::text[], $4::integer[])`,
        [
          insertedFiles.map((x) => x.entityId),
          insertedFiles.map(() => "component.file"),
          insertedFiles.map(() => "files"),
          inserted.rows.map((x) => x.id),
        ]
      );
    }

    if (updatedFiles.length > 0) {
      await db.query(
        `
        UPDATE components_component_files
        SET date = new_values.date, url = new_values.url
        FROM (
          SELECT UNNEST($1::timestamp[]) AS date, UNNEST($2::text[]) AS url, UNNEST($3::integer[]) AS id
        ) AS new_values
        WHERE components_component_files.id = new_values.id
        `,
        [
          updatedFiles.map((x) => x.date),
          updatedFiles.map((x) => x.url),
          updatedFiles.map((x) => x.id),
        ]
      );
    }

    await db.query(
      `UPDATE products SET updated_at = NOW() WHERE id = ANY($1::integer[])`,
      [goldProducts.map((x) => x.id)]
    );

    await db.query("COMMIT");
    transaction = false;

    await db.query(
      `UPDATE daily_imports SET processed = true, updated_at = $1 WHERE document_id = $2`,
      [new Date(), doc.document_id]
    );
  } catch (e) {
    console.error("Error in processMetal:", e);

    // Rollback transaction if it exists
    if (transaction) {
      try {
        await db.query("ROLLBACK");
      } catch (rollbackError) {
        console.error("Error rolling back transaction:", rollbackError);
      }
    }

    await db.query(
      `UPDATE daily_imports SET processed = false, updated_at = $1, notes = $2 WHERE document_id = $3`,
      [new Date(), e.toString(), doc.document_id]
    );

    throw e; // Re-throw to ensure Lambda reports failure
  }
};

/**
 * Metal Lambda handler function
 * Establishes database connection and processes metal/gold data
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
      METAL_FOLDER_PATH,
      db,
      processMetal,
      event.syncId,
      event.isLast
    );

    return {
      statusCode: 200,
      body: JSON.stringify({
        message: "Metal data import completed successfully",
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
