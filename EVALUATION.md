# Evaluate assigned imaging measurements with DataSHIELD

The previous evaluation registry and bespoke AUC/Cox/concordance/KM endpoints
have been removed. There is no administrator study-registration step.

After an ordinary DSI login, run an imaging workflow, then:

```r
run$assign("risk", columns = "risk_score")
dsBaseClient::ds.merge("risk", "clinical",
  by.x.names = "patient_id",
  by.y.names = "patient_id", newobj = "analysis", datasources = conns
)
dsBaseClient::ds.glm("analysis$endpoint ~ analysis$risk_score",
  family = "binomial", datasources = conns
)
cox <- dsSurvivalClient::ds.coxph.SLMA(
  "survival::Surv(time, event) ~ risk_score",
  dataName = "analysis",
  datasources = conns
)
metafor::rma.uni(
  yi = vapply(cox, function(x) x$coefficients[1, 1], numeric(1)),
  sei = vapply(cox, function(x) x$coefficients[1, 3], numeric(1)), method = "FE"
)
```

This is client-side meta-analysis of independent site estimates. It is not a
pooled Cox fit. Standard dsBase/dsSurvival controls apply. Use their installed
AUC/survival helpers directly; there is no imaging-specific replacement when a
particular standard function is unavailable. The executable complete example is
`dsImagingClient/inst/examples/plug-and-play.R`; its DSLite installation harness
is `tests/integration/plug_and_play_admin.R`.
