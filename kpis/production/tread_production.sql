-- Shift production. The calculation engine supplies the production date and bounds.
WITH src AS (
    SELECT
        p.MachineNo AS machine_no,
        p.ItemCode AS item_code,
        p.TotalQuantity AS quantity,
        p.MHECode AS mhe_code,
        'triplex' AS source_machine
    FROM MESInterface.TRIPLEX.O_Production AS p
    WHERE p.SyncTime >= :period_start AND p.SyncTime < :period_end
    UNION ALL
    SELECT
        p.MachineNo AS machine_no,
        p.ItemCode AS item_code,
        p.TotalQuantity AS quantity,
        p.MHECode AS mhe_code,
        'duplex' AS source_machine
    FROM MESInterface.Duplex.O_Production AS p
    WHERE p.SyncTime >= :period_start AND p.SyncTime < :period_end
    UNION ALL
    SELECT
        p.MachineNo AS machine_no,
        p.ItemCode AS item_code,
        p.TotalQuantity AS quantity,
        p.MHECode AS mhe_code,
        'dualex' AS source_machine
    FROM MESInterface.DualEx.O_Production AS p
    WHERE p.SyncTime >= :period_start AND p.SyncTime < :period_end
    UNION ALL
    SELECT
        p.MachineNo AS machine_no,
        p.ItemCode AS item_code,
        p.TotalQuantity AS quantity,
        p.MHECode AS mhe_code,
        'quintuplex' AS source_machine
    FROM MESInterface.QuintuPlex.O_Production AS p
    WHERE p.SyncTime >= :period_start AND p.SyncTime < :period_end
    UNION ALL
    SELECT
        p.MachineNo AS machine_no,
        p.ItemCode AS item_code,
        p.TotalQuantity AS quantity,
        p.MHECode AS mhe_code,
        'quadraplex' AS source_machine
    FROM MESInterface.Quadraplex.O_Production AS p
    WHERE p.SyncTime >= :period_start AND p.SyncTime < :period_end
),
item_category AS (       /* tread / sidewall flags from the item master category (all BOM rows of the item) */
    SELECT LOWER(REPLACE(REPLACE(TRIM(b.PLCBOMName), CHR(9), ''), ' ', '')) AS item_key,
           MAX(CASE WHEN LOWER(TRIM(mc.MESName)) = 'sidewall' THEN 1 ELSE 0 END) AS is_sidewall,
           MAX(CASE WHEN LOWER(TRIM(mc.MESName)) = 'tread'    THEN 1 ELSE 0 END) AS is_tread
    FROM MESInterface.dbo.BOM AS b
    INNER JOIN SmartIIOTQA.dbo.tblItemMaster AS im
        ON LOWER(REPLACE(REPLACE(TRIM(im.ItemCode), CHR(9), ''), ' ', '')) = LOWER(REPLACE(REPLACE(TRIM(b.MaterialCode_O), CHR(9), ''), ' ', ''))
    INNER JOIN SmartIIOTQA.dbo.tblMaterialCategoryMaster AS mc
        ON mc.ID = im.MCategoryID
    WHERE LOWER(TRIM(mc.MESName)) IN ('sidewall', 'tread')
    GROUP BY LOWER(REPLACE(REPLACE(TRIM(b.PLCBOMName), CHR(9), ''), ' ', ''))
),
labelled AS (
    SELECT
        p.machine_no,
        p.item_code,
        p.quantity,
        'Tread' AS product_type,
        CASE WHEN LOWER(TRIM(p.source_machine)) IN ('triplex', 'dualex') THEN 'NOS'
            WHEN LOWER(TRIM(p.source_machine)) IN ('quadraplex', 'duplex') THEN 'Meter'
            WHEN UPPER(TRIM(p.mhe_code)) LIKE 'CST%' THEN 'Meter'
            ELSE 'NOS' END AS unit_of_measurement
    FROM src AS p
    LEFT JOIN item_category AS ic ON ic.item_key = LOWER(REPLACE(REPLACE(TRIM(p.item_code), CHR(9), ''), ' ', ''))
    WHERE p.item_code IS NOT NULL
      AND CASE WHEN ic.is_sidewall = 1 AND ic.is_tread = 0 THEN 'sidewall'
                   WHEN ic.is_tread = 1 AND ic.is_sidewall = 0 THEN 'tread'
                   WHEN LOWER(REPLACE(REPLACE(TRIM(p.item_code), CHR(9), ''), ' ', '')) LIKE 'sw%' THEN 'sidewall'
                   ELSE 'tread' END = 'tread'
)
SELECT
    CASE WHEN GROUPING(machine_no) = 0 AND GROUPING(item_code) = 0 THEN 'Production_m_sku'
         WHEN GROUPING(machine_no) = 0 THEN 'Production_m'
         WHEN GROUPING(item_code)  = 0 THEN 'Production_sku'
         ELSE 'Production' END AS kpi_name,
    CONCAT('SHIFT ', REPLACE(CAST(:period_shift AS VARCHAR), 'Shift ', '')) AS granularity,
    CAST(:period_label_date AS DATE) AS "date",
    'BANMORE' AS plant,
    'Stock' AS section,
    'Extruder' AS sub_section,
    machine_no AS machine,
    product_type,
    item_code AS itemcode,
    unit_of_measurement,
    SUM(quantity) AS actual_value,
    COUNT(*) AS source_rows
FROM labelled
GROUP BY GROUPING SETS (
    (product_type, unit_of_measurement),
    (product_type, unit_of_measurement, machine_no),
    (product_type, unit_of_measurement, item_code),
    (product_type, unit_of_measurement, machine_no, item_code))
ORDER BY kpi_name, product_type, machine_no, item_code;
