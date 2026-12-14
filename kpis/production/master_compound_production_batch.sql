-- Shift production. The calculation engine supplies the production date and bounds.
WITH src AS (
    SELECT
        p.machineName AS machine_no,
        p.itemCode AS item_code,
        p.productionID AS production_id
    FROM MESInterface.MM.O_ProductionM AS p
    WHERE p.dtandTime >= :period_start AND p.dtandTime < :period_end
),
im_latest AS (          /* latest item-master version per item code (JSON: QUALIFY ROW_NUMBER ... = 1) */
    SELECT v.ItemCode, v.MCategoryID
    FROM (
        SELECT im.ItemCode, im.MCategoryID, ROW_NUMBER() OVER (PARTITION BY LOWER(REPLACE(REPLACE(TRIM(im.ItemCode), CHR(9), ''), ' ', ''))
                                        ORDER BY im.CreatedDate DESC NULLS LAST, im.ItemID DESC NULLS LAST) AS rn
        FROM SmartIIOTQA.dbo.tblItemMaster AS im) AS v
    WHERE v.rn = 1
),
item_cat AS (            /* item codes whose BOM output material carries the category */
    SELECT DISTINCT LOWER(REPLACE(REPLACE(TRIM(b.PLCBOMName), CHR(9), ''), ' ', '')) AS item_key
    FROM MESInterface.dbo.BOM AS b
    INNER JOIN im_latest AS im
        ON LOWER(REPLACE(REPLACE(TRIM(im.ItemCode), CHR(9), ''), ' ', '')) = LOWER(REPLACE(REPLACE(TRIM(b.MaterialCode_O), CHR(9), ''), ' ', ''))
    INNER JOIN SmartIIOTQA.dbo.tblMaterialCategoryMaster AS mc
        ON mc.ID = im.MCategoryID
    WHERE LOWER(TRIM(mc.MESName)) IN ('master compound')
),
labelled AS (
    SELECT
        p.machine_no,
        p.item_code,
        p.production_id,
        'Master Compound' AS product_type,
        'Batch' AS unit_of_measurement
    FROM src AS p
    WHERE p.production_id IS NOT NULL
      AND EXISTS (SELECT 1 FROM item_cat AS c WHERE c.item_key = LOWER(REPLACE(REPLACE(TRIM(p.item_code), CHR(9), ''), ' ', '')))
)
SELECT
    CASE WHEN GROUPING(machine_no) = 0 AND GROUPING(item_code) = 0 THEN 'Production_m_sku'
         WHEN GROUPING(machine_no) = 0 THEN 'Production_m'
         WHEN GROUPING(item_code)  = 0 THEN 'Production_sku'
         ELSE 'Production' END AS kpi_name,
    CONCAT('SHIFT ', REPLACE(CAST(:period_shift AS VARCHAR), 'Shift ', '')) AS granularity,
    CAST(:period_label_date AS DATE) AS "date",
    'BANMORE' AS plant,
    'Mixing' AS section,
    CAST(NULL AS VARCHAR(50)) AS sub_section,
    machine_no AS machine,
    product_type,
    item_code AS itemcode,
    unit_of_measurement,
    COUNT(DISTINCT production_id) AS actual_value,
    COUNT(*) AS source_rows
FROM labelled
GROUP BY GROUPING SETS (
    (product_type, unit_of_measurement),
    (product_type, unit_of_measurement, machine_no),
    (product_type, unit_of_measurement, item_code),
    (product_type, unit_of_measurement, machine_no, item_code))
ORDER BY kpi_name, product_type, machine_no, item_code;
