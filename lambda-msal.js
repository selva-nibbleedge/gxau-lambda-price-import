const { getDbPool, createDbConnection, readFilesFromS3 } = require("./shared");

// S3 folder path for MSAL data
const MSAL_FOLDER_PATH = "gxaustralia/inbound/msal/";

/**
 * Processes metal products bar list files
 * Updates multiple metal products with latest bar list
 *
 * @param {Array} records - Records from CSV
 * @param {Object} doc - Daily import document record
 * @param {String} uploadedFile - Uploaded file URL
 * @param {Object} db - Database connection
 */
const processMsal = async (records, doc, uploadedFile, db) => {
  let transaction;
  try {
    await db.query("BEGIN");
    transaction = true;

    const metalTickers = ["GOLD", "ETPMAG", "ETPMPD", "ETPMPM", "ETPMPT"];

    let notes = "";
    const fundDownloads = (
      await db.query(
        `SELECT
          p.id AS product_id,
          p.ticker,
          fund_docs.documents
        FROM products p
        LEFT JOIN LATERAL (
          SELECT json_build_object(
            'id', ccfd.id,
            'show_expand_button', ccfd.show_expand_button,
            'items_before_expand', ccfd.items_before_expand,
            'files', COALESCE(json_agg(json_build_object(
              'id', ccf.id,
              'name', ccf.name,
              'date', ccf.date,
              'url', ccf.url
            ) ORDER BY ccfdc.order), '[]'::json)
          ) AS documents
          FROM products_cmps pc
          JOIN components_component_fund_downloads ccfd ON pc.cmp_id = ccfd.id
          LEFT JOIN components_component_fund_downloads_cmps ccfdc 
            ON ccfdc.entity_id = ccfd.id AND ccfdc.component_type = 'component.file'
          LEFT JOIN components_component_files ccf ON ccfdc.cmp_id = ccf.id
          WHERE pc.entity_id = p.id
            AND pc.component_type = 'component.fund-downloads'
            AND pc.field = 'documents'
          GROUP BY ccfd.id, ccfd.show_expand_button, ccfd.items_before_expand
          LIMIT 1
        ) fund_docs ON TRUE
        WHERE p.ticker = ANY($1::text[])
        ORDER BY p.id;
        `,
        [metalTickers]
      )
    ).rows;

    if (fundDownloads.length < metalTickers.length) {
      notes = `Product not found`;
    }

    const missingFundDownloads = fundDownloads.filter((x) => !x.documents);
    if (missingFundDownloads.length > 0) {
      const inserted = await db.query(
        `
          INSERT INTO components_component_fund_downloads (show_expand_button, items_before_expand)
          SELECT false, 10 FROM generate_series(1, $1)
          RETURNING id
        `,
        [missingFundDownloads.length]
      );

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
      [fundDownloads.map((x) => x.product_id)]
    );

    await db.query("COMMIT");
    transaction = false;

    await db.query(
      `UPDATE daily_imports SET processed = true, notes = $1, updated_at = $2 WHERE document_id = $3`,
      [notes, new Date(), doc.document_id]
    );
  } catch (e) {
    console.error("Error in processMsal:", e);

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
      [new Date(), e.toString().substring(0, 1000), doc.document_id] // Limit error message length
    );

    throw e; // Re-throw to ensure Lambda reports failure
  }
};

/**
 * MSAL Lambda handler function
 * Establishes database connection and processes MSAL data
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
      MSAL_FOLDER_PATH,
      db,
      processMsal,
      event.syncId,
      event.isLast
    );

    return {
      statusCode: 200,
      body: JSON.stringify({
        message: "MSAL data import completed successfully",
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
