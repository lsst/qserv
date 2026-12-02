-- Chunk confinement test. d.objectId < 0 matches nothing, so this ensures
-- that the Source lookup is properly confined to prevent duplicate rows.
-- pragma sortresult
SELECT s.sourceId, o.objectId, d.objectId
FROM Source s LEFT JOIN Object d ON s.objectId=d.objectId AND d.objectId<0, Object o
WHERE scisql_angSep(s.raObject,s.declObject,o.ra_PS,o.decl_PS)<0.005
  AND s.sourceId >= 9100000000000001;
