-- Ensure spatial joins can use Object overlap rows while preserving a
-- LEFT JOIN to Source
-- pragma sortresult
SELECT a.objectId, c.objectId, b.sourceId
FROM Object a
JOIN Object c ON scisql_angSep(a.ra_PS, a.decl_PS, c.ra_PS, c.decl_PS) < 0.005
LEFT JOIN Source b ON a.objectId = b.objectId AND b.sourceId >= 9100000000000003
WHERE a.objectId >= 9000000000000001;
