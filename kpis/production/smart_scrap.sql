-- SMART visual inspection and curing NCM scrap (status 5) for the queried part of a shift.
WITH scrap_events AS (
    SELECT
        TRIM(SUBSTRING(CAST(vi.gtbarCode AS VARCHAR), 1, 50)) AS barcode,
        wc.name AS machine_no,
        COALESCE(rm.name, CONCAT('(recipe ', CAST(vi.tbmrecipeID AS VARCHAR), ')')) AS item_code,
        da.name AS defect_area,
        dm.defectName AS defect_name,
        vi.dtandTime AS event_time
    FROM SMARTMESBTP.dbo.PCRVisualInspection AS vi
    LEFT JOIN SMARTMESBTP.dbo.PCRDefectMaster AS dm ON dm.iD = vi.defectID
    LEFT JOIN SMARTMESBTP.dbo.PCRDefectArea AS da ON da.ID = vi.defectAreaID
    LEFT JOIN SMARTMESBTP.dbo.recipeMaster AS rm ON rm.iD = vi.tbmrecipeID
    LEFT JOIN SMARTMESBTP.dbo.wcMaster AS wc ON wc.iD = vi.curingWcID
    WHERE vi.status = 5
      AND vi.dtandTime >= :period_start AND vi.dtandTime < :period_end

    UNION ALL

    SELECT
        TRIM(SUBSTRING(CAST(n.Barcode AS VARCHAR), 1, 50)),
        COALESCE(wc.name, 'NCM Disposal'),
        TRIM(n.Recipe),
        'ENGINEERING',
        n.DefectName,
        n.dtandtime
    FROM SMARTMESBTP.dbo.CuringNCM AS n
    LEFT JOIN SMARTMESBTP.dbo.wcMaster AS wc ON wc.iD = n.Wcid
    WHERE TRIM(CAST(n.status AS VARCHAR)) = '5'
      AND n.dtandtime >= :period_start AND n.dtandtime < :period_end
),
ranked AS (
    SELECT barcode, machine_no, item_code, defect_name, defect_area,
        ROW_NUMBER() OVER (
            PARTITION BY barcode
            ORDER BY event_time DESC, defect_area ASC NULLS FIRST
        ) AS event_rank
    FROM scrap_events
),
labelled AS (
    -- Keep each row's machine, SKU and reason, using the latest defect area per barcode.
    SELECT barcode, machine_no, item_code, defect_name,
        MAX(CASE WHEN event_rank = 1 THEN defect_area END) OVER (
            PARTITION BY barcode
        ) AS defect_area
    FROM ranked
)
SELECT
    CASE WHEN GROUPING(defect_area) = 1 THEN 'Scrap'
         WHEN GROUPING(defect_name) = 0 THEN 'Scrap_reason'
         WHEN GROUPING(machine_no) = 0 AND GROUPING(item_code) = 0 THEN 'Scrap_m_sku'
         WHEN GROUPING(machine_no) = 0 THEN 'Scrap_m'
         WHEN GROUPING(item_code) = 0 THEN 'Scrap_sku'
         ELSE 'Scrap_s' END AS kpi_name,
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
FROM labelled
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
