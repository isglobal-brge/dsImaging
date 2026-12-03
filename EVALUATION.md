# Frozen per-site evaluation (0.7.0)

`imagingEvaluateDS()` evaluates an administrator-registered foundation-model
score. Its only analyst arguments are an authorized imaging handle, a public
evaluation ID and a fixed metric name. It cannot accept a clinical data.frame,
formula, score vector, subset, new outcome, cutpoint or time grid.

## Register the study at each site

Run the following inside the site's administrative R process, where `site_env`
owns an authorized handle and `outcomes` is an administrator-validated table:

```r
dsImaging::imaging_evaluation_register(
  "img", "pai_external_validation", risk_asset = published_asset_id,
  outcomes = outcomes, id_col = "sample_id",
  time_col = "time", event_col = "event",
  eligibility = "pai_730d", protocol_id = "pai_bontempi_981035d8_os",
  cutpoint = 0.460321433153684, time_grid = c(365, 730, 1095),
  policy = list(min_cases = 10L, min_controls = 10L,
    min_group = 10L, min_events = 5L, km_probability_step = .05),
  owner_env = site_env)
```

The outcome table must contain every admitted sample exactly once, with one
sample per patient. The risk table must be a complete admitted `embedding_table`
published by `foundation_model`, with numeric `risk_score` in [0,1]. It is read
directly through the asset authorization boundary; it is never assigned into an
analyst-selected workspace table. The registry freezes the canonical join, full
asset digest, provenance digest, collection seal, eligibility, threshold, public
protocol/model identity and disclosure policy. AUC-only studies can set both
`time_col` and `event_col` to `NULL` and use `eligibility="complete"`.

The portable `model_content_sha256` covers architecture, encoder/head content and
risk definition; `preprocessing_sha256` pins the profile. Both are required for
cross-site comparability. Installation-manifest hashes include local source URLs
and download dates and therefore remain only in the private provenance digest.
They cannot define the cross-site statistical estimand.

The site must use stable, consistent patient privacy identifiers across imaging
dataset aliases. Cross-dataset patient identity cannot be inferred if an
administrator deliberately assigns incompatible IDs. No analyst API controls
these identifiers.

The node-private SQLite asset database holds the immutable registration and a
persistent patient-overlap ledger. Re-registering the same evaluation is allowed
only when every part is identical. A changed dataset roster, outcome, score,
model profile, cutpoint, grid or policy is rejected, including under another
evaluation ID. A new dataset registration with any overlapping patient privacy
ID is also rejected. Independent nonoverlapping cohorts can be registered.
Closing sessions, restarting R and recovering handles cannot reset this ledger.
Back up this database with the asset catalog; deleting it discards this protection.
There is deliberately no analyst reset or replacement method. Simultaneous model
sensitivities on the same people would require an explicitly designed joint
release contract; bypassing the ledger with a new dataset name is not supported.

All DataSHIELD releases reauthorize the current handle, collection seal, roster,
asset visibility/content and provenance. Missing/revoked/modified sources fail
with one generic authorization error. Numeric fit failures and unsupported cells
return only `list(status="suppressed", metric=...)`, with no failed-cell reason
or count. Node `nfilter.subset` and `nfilter.tab` floors apply under every privacy
profile, including synthetic and trusted modes; registration can strengthen them.

## Fixed statistical definitions

The patient is the sampling unit. Scores and outcomes are complete; the analyst
cannot request complete-case deletion or alternate observation multiplicities.
`protocol_id` records the endpoint definition before evaluation; the analyst
cannot rename it to repurpose a response. All successful responses identify the
public protocol, preprocessing profile, synthetic-stand-in status and an
`estimand_id` derived only from public method settings. Private roster hashes
never leave the site.

| Metric | Estimand and uncertainty | Required support | Released fields |
| --- | --- | --- | --- |
| `auc` | Probability that the frozen score of an adverse-endpoint case exceeds a control, plus half the tie probability. DeLong placement SE: `var(case_placements)/n_case + var(control_placements)/n_control`. | Minimum cases and controls separately (defaults 10 each). | AUC, SE, 95% normal Wald limits clipped to [0,1]. |
| `cox_score` | Unadjusted proportional-hazards association per **one probability unit** of frozen risk. The score is not standardized or refitted. Efron event ties, exact duration ties, ordinary model-based SE and Cox Wald test. | Minimum patients and events separately in both groups defined by the frozen risk cutpoint (defaults 10 patients and 5 events). | HR, log HR, **SE(log HR)**, 95% exponentiated Wald limits, Wald p-value. |
| `cox_group` | Unadjusted HR for risk **strictly greater** than the frozen cutpoint versus risk at or below it; otherwise identical Cox contract. | Same group/event gates. | Same Cox aggregate fields. |
| `c` | Harrell C of the frozen score: higher risk predicts earlier event. Comparable event/censor pairs tied in duration count with event preceding censoring; event/event duration ties do not count; score ties receive half credit. Exact stored duration ties (`timefix=FALSE`). Infinitesimal-jackknife SE. | Same group/event gates. Undefined comparable-pair sets or variance fail closed. | C, SE, 95% normal Wald limits clipped to [0,1]. |
| `km` | Kaplan–Meier survival within the two fixed risk groups, evaluated on at most 12 administrator-fixed times and rounded to the fixed probability step (default .05; cannot be finer than .05). | Each group passes size/events; patients remaining after every grid time pass size; each nonzero event and censor count in every interval separately passes the event floor. | Only fixed time, rounded low-group survival and rounded high-group survival; no precision beyond the fixed rounding step. |

The DeLong estimator uses the single-score diagonal of the generalized
U-statistic covariance construction; it does not reproduce the original Pai
bootstrap interval. [DeLong et al. (1988)](https://pubmed.ncbi.nlm.nih.gov/3203132/).
The survival implementation explicitly fixes `timewt="n"`, `reverse=TRUE`, exact
ties and the infinitesimal-jackknife variance.
[survival concordance documentation](https://stat.ethz.ch/R-manual/R-patched/library/survival/help/concordance.html).

No method returns patient identifiers, individual predictions or outcomes,
event times, censor counts, score histograms, pair counts, numbers at risk,
baseline hazard, residuals or an unfiltered fit object. KM suppression is for
the entire result, preventing a small interval from being reconstructed by
comparing adjacent supported entries. Probability rounding also prevents
recovering a high-precision product of risk-set fractions. The threshold,
event-time grid and roster are fixed before requests, and exact repeated calls
contain no new information. These are deterministic disclosure gates and
aggregate restrictions, not a differential-privacy guarantee or protection
against an administrator who can read the original data.

## Pai/Bontempi replication eligibility

`eligibility="pai_730d"` implements the pinned notebook's **historical** rule:
exclude event-free follow-up strictly below 730 days before **all** metrics.
The adverse binary endpoint is follow-up strictly below 730 days among this
eligible roster. Duration exactly 730 is a control, including a death at that
time. This reverses both the notebook's survival endpoint and survival
probability, giving the same AUC with adverse-endpoint risk. The same eligible
rows are used for Cox, C and KM, retaining the notebook's conditioning limitation.

The administrator must derive RADIO duration as last-known-alive date minus CT
date and event as status `Dead`; LUNG1 uses the published `Survival.time` and
`deadstatus.event`. Released-feature availability must be reconciled before
admission; the method does not invent missing cases. The frozen risk split is
`risk_score > 0.460321433153684`, based on the 88-value HarvardRT median. This is
the binary HR target of the published notebook; the continuous-score HR is a
different estimand. Its plotted p-value is Cox Wald, not log-rank.
[Pinned notebook, tag v.2.1.0, commit 981035d8568640f4a58879762cb2fa6d9f4185d1](https://github.com/ImagingDataCommons/idc-radiomics-reproducibility/blob/981035d8568640f4a58879762cb2fa6d9f4185d1/notebooks/pai_complete_inference.ipynb).

## Analyst use and interpretation

```r
auc <- dsImagingClient::ds.imaging.auc(conns, "pai_external_validation")
hr <- dsImagingClient::ds.imaging.cox(conns, "pai_external_validation", "group")
c_index <- dsImagingClient::ds.imaging.concordance(conns, "pai_external_validation")
km <- dsImagingClient::ds.imaging.km(conns, "pai_external_validation")
hr_fixed <- dsImagingClient::ds.imaging.meta(hr, "fixed")
hr_random <- dsImagingClient::ds.imaging.meta(hr, "random")
auc_random <- dsImagingClient::ds.imaging.meta(auc, "random")
```

Meta-analysis uses inverse-variance weights. HRs use log HR and SE(log HR);
AUC and C use the logit and delta-method SE. Random effects uses the
DerSimonian–Laird nonnegative moment estimate of between-site variance and normal
Wald intervals. Q, I-squared and normalized weights are client-derived outputs.
This is not REML or Hartung–Knapp inference; heterogeneity is imprecisely estimated
with two or three sites. [DerSimonian and Laird (1986)](https://doi.org/10.1016/0197-2456(86)90046-2).

The helper requires at least two independently named, unsuppressed sites with
matching public estimand IDs. It refuses to silently remove suppressed sites,
zero-SE estimates or boundary probabilities. Client naming does not establish
patient independence across institutions; the study protocol must ensure it.
KM is deliberately not meta-analysed by this helper.

Local AUC and C omit all cross-site patient pairs; averaging or meta-analysing
them cannot recover pooled discrimination. Separate Cox fits plus meta-analysis
also differ from pooled or site-stratified Cox regression. MAASTRO can evaluate
its complete eligible LUNG1 cohort locally. Stanford/VA meta-analysis is a new
institution-level synthesis, not a recovery of the original combined RADIO HR
2.40 or AUC .65. Compare federation with the identical site-by-site central
calculation; keep the authors' combined-cohort reference as a separate target.

## Verification

`tests/testthat/test-evaluation.R` checks AUC against independently formed
case-control placements, survival estimates against the fixed `survival`
reference, exact time/score ties, generic small-cell suppression, persistent
changed-roster/alias rejection, source mutation and handle revocation, strict
730-day eligibility, KM interval/risk-set gates and tightened node floors.
Client tests verify public-only call construction, hand-calculated fixed and
random effects, logit variance and refusal of partial/changed protocols.
The synthetic study can establish numerical integration only; real model
feature parity and the published clinical results remain separate gates.
