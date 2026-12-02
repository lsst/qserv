-- Select one boundary match using an index lookup (== dispatch to one chunk).
-- If the wrong core table is chosen, we'll lose rows.
-- See DM-57188.
-- pragma sortresult
SELECT r.refObjectId, s.id
FROM qcase05_1.RefObject AS r
JOIN qcase05_matches.RefDeepSrcMatch AS m ON r.refObjectId = m.refObjectId
JOIN qcase05_2.RunDeepSource AS s ON m.deepSourceId = s.id
WHERE r.refObjectId = 8000000000000000001;
