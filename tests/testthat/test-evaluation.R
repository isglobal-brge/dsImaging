test_that("statistics require no imaging evaluation registry or aggregate", {
  exports <- getNamespaceExports("dsImaging")
  expect_false(any(c("imaging_evaluation_register", "imagingEvaluateDS",
    "imaging_map_summary_register", "imagingMapSummaryDS") %in% exports))
  withr::local_options(list(dsimaging.asset_db = tempfile(fileext = ".sqlite")))
  db <- dsImaging:::.asset_db_connect()
  on.exit(dsImaging:::.asset_db_close(db))
  expect_false(any(grepl("evaluation|summary_patients", DBI::dbListTables(db))))
})

test_that("upgrades remove retired ledgers while retaining the asset catalog", {
  withr::local_options(list(dsimaging.asset_db=tempfile(fileext=".sqlite")))
  db <- dsImaging:::.asset_db_connect()
  for (table in c("imaging_evaluations", "imaging_evaluation_patients", "imaging_map_summaries", "imaging_map_summary_patients"))
    DBI::dbWriteTable(db, table, data.frame(retired=1L))
  dsImaging:::.asset_db_close(db)
  db <- dsImaging:::.asset_db_connect()
  on.exit(dsImaging:::.asset_db_close(db))
  expect_true("assets" %in% DBI::dbListTables(db))
  expect_false(any(grepl("evaluation|map_summar", DBI::dbListTables(db))))
})
