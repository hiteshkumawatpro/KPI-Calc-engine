-- Shift production. The calculation engine supplies the production date and bounds.
WITH src AS (
    SELECT
        p.MachineNo AS machine_no,
        p.ItemCode AS item_code,
        p.TotalQuantity AS quantity
    FROM MESInterface.FRC.O_Production AS p
    WHERE p.SyncTime >= :period_start AND p.SyncTime < :period_end
),
labelled AS (
    SELECT
        p.machine_no,
        p.item_code,
        p.quantity,
        'Ply Mother Roll' AS product_type,
        'Meter' AS unit_of_measurement
    FROM src AS p
    WHERE EXISTS (SELECT 1 FROM MESInterface.dbo.BOM AS b
                   WHERE LOWER(REPLACE(REPLACE(TRIM(b.PLCBOMName), CHR(9), ''), ' ', '')) = LOWER(REPLACE(REPLACE(TRIM(p.item_code), CHR(9), ''), ' ', ''))
                     AND LOWER(TRIM(b.Equipment)) IN ('four roll calendar', '4rc')
                     AND LOWER(TRIM(b.MaterialGroup_IN)) = 'final compound')
      AND (EXISTS (SELECT 1 FROM MESInterface.dbo.BOM AS b
                   WHERE LOWER(REPLACE(REPLACE(TRIM(b.PLCBOMName), CHR(9), ''), ' ', '')) = LOWER(REPLACE(REPLACE(TRIM(p.item_code), CHR(9), ''), ' ', ''))
                     AND LOWER(TRIM(b.Equipment)) IN ('four roll calendar', '4rc')
                     AND LOWER(TRIM(b.MaterialGroup_IN)) = 'nylon fabric')
           OR EXISTS (SELECT 1 FROM MESInterface.dbo.BOM AS b
                   WHERE LOWER(REPLACE(REPLACE(TRIM(b.PLCBOMName), CHR(9), ''), ' ', '')) = LOWER(REPLACE(REPLACE(TRIM(p.item_code), CHR(9), ''), ' ', ''))
                     AND LOWER(TRIM(b.Equipment)) IN ('four roll calendar', '4rc')
                     AND LOWER(TRIM(b.MaterialGroup_IN)) = 'polyster'))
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
    '4 Roll' AS sub_section,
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
