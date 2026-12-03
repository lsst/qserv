-- Source has no overlap, so this test ensures subChunkId duplicate filtering
-- has been applied to the query.
-- pragma sortresult
SELECT s.sourceId, o.objectId FROM Source s, Object o
WHERE scisql_angSep(s.raObject,s.declObject,o.ra_PS,o.decl_PS)<0.005
  AND s.sourceId >= 9100000000000001;
