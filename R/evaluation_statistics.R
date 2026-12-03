# Every statistic below works only on the immutable administrator snapshot.

.imaging_evaluation_auc <- function(score, endpoint) {
  cases <- sort(score[endpoint == 1])
  controls <- sort(score[endpoint == 0])
  count_equal <- function(x, reference) {
    runs <- rle(reference)
    index <- match(x, runs$values)
    result <- runs$lengths[index]
    result[is.na(result)] <- 0L
    result
  }
  v_case <- (findInterval(cases, controls) -
    0.5 * count_equal(cases, controls)) / length(controls)
  v_control <- (length(cases) - findInterval(controls, cases) +
    0.5 * count_equal(controls, cases)) / length(cases)
  c(estimate = mean(v_case), se = sqrt(stats::var(v_case) / length(cases) +
    stats::var(v_control) / length(controls)))
}

.imaging_evaluation_probability <- function(value) {
  estimate <- unname(value[["estimate"]])
  se <- unname(value[["se"]])
  if (length(estimate) != 1L || length(se) != 1L ||
      any(!is.finite(c(estimate, se))) || estimate < 0 || estimate > 1 || se < 0)
    stop("Statistic unavailable.", call. = FALSE)
  z <- stats::qnorm(0.975)
  list(estimate = estimate, se = se,
    lower = max(0, estimate - z * se), upper = min(1, estimate + z * se),
    scale = "probability", confidence = 0.95)
}

.imaging_evaluation_cox <- function(data, grouped) {
  data$predictor <- if (grouped) data$group else data$risk_score
  fit <- withCallingHandlers(survival::coxph(
    survival::Surv(time, event) ~ predictor, data = data, ties = "efron",
    singular.ok = FALSE, model = FALSE, x = FALSE, y = FALSE,
    control = survival::coxph.control(timefix = FALSE)),
    warning = function(w) stop("Cox estimate unavailable.", call. = FALSE))
  coefficient <- unname(stats::coef(fit)[[1L]])
  se <- sqrt(unname(stats::vcov(fit)[1L, 1L]))
  z <- stats::qnorm(0.975)
  limits <- exp(coefficient + c(-1, 1) * z * se)
  if (any(!is.finite(c(coefficient, se, limits))) || se <= 0 ||
      any(limits <= 0)) stop("Cox estimate unavailable.", call. = FALSE)
  list(estimate = exp(coefficient), se = se, lower = limits[[1L]],
    upper = limits[[2L]], log_hr = coefficient, scale = "log_hr",
    confidence = 0.95,
    p_value = 2 * stats::pnorm(abs(coefficient / se), lower.tail = FALSE))
}

.imaging_evaluation_km <- function(data, grid, policy) {
  if (!length(grid)) stop("KM summary unavailable.", call. = FALSE)
  output <- data.frame(time = grid)
  for (group in 0:1) {
    rows <- data[data$group == group, , drop = FALSE]
    previous <- -Inf
    for (time in grid) {
      inside <- rows$time > previous & rows$time <= time
      events <- sum(inside & rows$event == 1)
      censors <- sum(inside & rows$event == 0)
      if (sum(rows$time > time) < policy$min_group ||
          (events > 0 && events < policy$min_events) ||
          (censors > 0 && censors < policy$min_events))
        stop("KM summary unavailable.", call. = FALSE)
      previous <- time
    }
    fit <- survival::survfit(survival::Surv(time, event) ~ 1, data = rows,
      conf.int = FALSE, timefix = FALSE)
    values <- summary(fit, times = grid, extend = FALSE)$surv
    if (length(values) != length(grid) || any(!is.finite(values)))
      stop("KM summary unavailable.", call. = FALSE)
    output[[if (group == 0) "survival_low" else "survival_high"]] <-
      pmin(1, pmax(0, round(values / policy$km_probability_step) *
        policy$km_probability_step))
  }
  list(summary = output, probability_step = policy$km_probability_step,
    scale = "coarse_survival_probability")
}

.imaging_evaluation_compute <- function(entry, metric) {
  data <- entry$data[entry$data$eligible, , drop = FALSE]
  policy <- entry$policy
  floor <- max(.get_nfilter_subset(), .get_nfilter_tab())
  for (key in c("min_cases", "min_controls", "min_group", "min_events"))
    policy[[key]] <- max(policy[[key]], floor)
  if (metric == "auc") {
    if (sum(data$endpoint == 1) < policy$min_cases ||
        sum(data$endpoint == 0) < policy$min_controls)
      stop("Statistic unavailable.", call. = FALSE)
    return(.imaging_evaluation_probability(
      .imaging_evaluation_auc(data$risk_score, data$endpoint)))
  }
  if (!requireNamespace("survival", quietly = TRUE))
    stop("Survival capability unavailable.", call. = FALSE)
  if (!isTRUE(entry$public$survival_available))
    stop("Survival outcomes unavailable.", call. = FALSE)
  data$group <- as.integer(data$risk_score > entry$public$cutpoint)
  for (group in 0:1) {
    if (sum(data$group == group) < policy$min_group ||
        sum(data$group == group & data$event == 1) < policy$min_events)
      stop("Statistic unavailable.", call. = FALSE)
  }
  if (metric %in% c("cox_score", "cox_group"))
    return(.imaging_evaluation_cox(data, grouped = metric == "cox_group"))
  if (metric == "c") {
    fit <- survival::concordance(survival::Surv(time, event) ~ risk_score,
      data = data, reverse = TRUE, timewt = "n", timefix = FALSE,
      influence = 0L, ranks = FALSE)
    return(.imaging_evaluation_probability(c(estimate = fit$concordance,
      se = sqrt(fit$var))))
  }
  .imaging_evaluation_km(data, entry$public$time_grid, policy)
}

#' Evaluate an approved frozen foundation-model score at one site
#'
#' DataSHIELD aggregate method. Arguments select only an administrator-registered
#' evaluation and fixed estimand, never rows, columns, scores, cutpoints or times.
#' Resource authorization and the frozen asset are checked on every call.
#'
#' @param handle_symbol Initialized imaging handle.
#' @param evaluation_id Administrator-approved public evaluation identifier.
#' @param metric One of \code{"auc"}, \code{"cox_score"}, \code{"cox_group"},
#'   \code{"c"}, or \code{"km"}.
#' @return An allowlisted aggregate with status \code{"ok"}, or the same generic
#'   \code{"suppressed"} status for every unsupported cell/fit. No raw count,
#'   identifier, event time, risk set, prediction, residual or model object leaves.
#' @export
imagingEvaluateDS <- function(handle_symbol, evaluation_id,
                              metric = "auc") {
  .dsimaging_require_literal_arguments()
  evaluation_id <- .imaging_evaluation_id(evaluation_id)
  if (!is.character(metric) || length(metric) != 1L || is.na(metric) ||
      !metric %in% c("auc", "cox_score", "cox_group", "c", "km"))
    stop("Unknown approved evaluation metric.", call. = FALSE)
  owner_env <- parent.frame()
  entry <- tryCatch({
    authorized <- .authorized_imaging_dataset(handle_symbol, owner_env = owner_env)
    .imaging_evaluation_resolve(authorized, evaluation_id)
  }, error = function(e) NULL)
  if (is.null(entry)) stop("Frozen evaluation is unavailable or unauthorized.", call. = FALSE)
  value <- tryCatch(withCallingHandlers(.imaging_evaluation_compute(entry, metric),
    warning = function(w) stop("Statistic unavailable.", call. = FALSE)),
    error = function(e) NULL)
  if (is.null(value)) return(list(status = "suppressed", metric = metric))
  definition <- switch(metric, auc = "binary_auc_delong_half_ties",
    cox_score = "cox_efron_per_unit_risk_wald", cox_group = "cox_efron_high_vs_low_wald",
    c = "harrell_c_ij_event_before_same_time_censor",
    km = "km_fixed_grid_rounded_group_survival")
  estimand <- entry$public
  if (metric != "km") estimand$time_grid <- NULL
  if (metric %in% c("auc", "c", "cox_score")) estimand$cutpoint <- NULL
  if (metric == "auc") estimand$survival_available <- NULL
  c(list(status = "ok", metric = metric, definition = definition,
    protocol_id = entry$public$protocol_id, profile = entry$public$profile,
    standin = entry$public$standin,
    estimand_id = .imaging_evaluation_hash(list(public = estimand, metric = metric))),
    value)
}
