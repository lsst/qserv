-- Similar to 1076, but the dilated lookup must reach sources in a neighboring
-- chunk.
-- pragma sortresult
SELECT s.sourceId, o.objectId FROM Object o, Source s
WHERE scisql_angSep(s.raObject, s.declObject, o.ra_PS, o.decl_PS) < 0.005
  AND o.objectId = 9000000000000003;
