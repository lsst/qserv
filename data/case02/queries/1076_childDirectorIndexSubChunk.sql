-- Source is the core table, so the index lookup on Object needs overlap. The
-- lookup must be dilated to reach sources in neighboring sub-chunks.
-- pragma sortresult
SELECT s.sourceId, o.objectId FROM Source s, Object o
WHERE scisql_angSep(s.raObject, s.declObject, o.ra_PS, o.decl_PS) < 0.005
  AND o.objectId = 9000000000000001;
