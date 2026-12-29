-- SMART visual inspection rework (status 4) for the queried part of a shift.
WITH inspections AS (
    SELECT
        TRIM(SUBSTRING(CAST(vi.gtbarCode AS VARCHAR), 1, 50)) AS barcode,
        wc.name AS machine_no,
        COALESCE(rm.name, CONCAT('(recipe ', CAST(vi.tbmrecipeID AS VARCHAR), ')')) AS item_code,
        da.name AS defect_area,
        dm.defectName AS defect_name
    FROM SMARTMESBTP.dbo.PCRVisualInspection AS vi
    LEFT JOIN SMARTMESBTP.dbo.PCRDefectMaster AS dm ON dm.iD = vi.defectID
    LEFT JOIN SMARTMESBTP.dbo.PCRDefectArea AS da ON da.ID = vi.defectAreaID
    LEFT JOIN SMARTMESBTP.dbo.recipeMaster AS rm ON rm.iD = vi.tbmrecipeID
    LEFT JOIN SMARTMESBTP.dbo.wcMaster AS wc ON wc.iD = vi.curingWcID
    WHERE vi.status = 4
      AND vi.dtandTime >= :period_start AND vi.dtandTime < :period_end
)
SELECT
    CASE WHEN GROUPING(defect_area) = 1 THEN 'Rework'
         WHEN GROUPING(defect_name) = 0 THEN 'Rework_reason'
         WHEN GROUPING(machine_no) = 0 AND GROUPING(item_code) = 0 THEN 'Rework_m_sku'
         WHEN GROUPING(machine_no) = 0 THEN 'Rework_m'
         WHEN GROUPING(item_code) = 0 THEN 'Rework_sku'
         ELSE 'Rework_s' END AS kpi_name,
    CONCAT('SHIFT ', REPLACE(CAST(:period_shift AS VARCHAR), 'Shift ', '')) AS granularity,
    CAST(:period_label_date AS DATE) AS "date",
    'Curing' AS section,
    defect_area AS sub_section,
    machine_no AS machine,
    item_code AS itemcode,
    defect_name AS remarks,
    'Cured Tyre' AS product_type,
    'NOS' AS unit_of_measurement,
    COUNT(DISTINCT barcode) AS actual_value
FROM inspections
GROUP BY GROUPING SETS (
    (),
    (defect_area),
    (defect_area, defect_name),
    (defect_area, machine_no),
    (defect_area, item_code),
    (defect_area, machine_no, item_code)
)
HAVING COUNT(*) > 0
ORDER BY kpi_name, sub_section, machine, itemcode, remarks;
