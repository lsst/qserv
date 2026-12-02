-- Chunk confinement with scisql_s2PtInCircle
-- pragma sortresult
SELECT s.sourceId, o.objectId FROM Source s, Object o
WHERE scisql_s2PtInCircle(s.raObject,s.declObject,o.ra_PS,o.decl_PS,0.005)=1
  AND s.sourceId >= 9100000000000001;
