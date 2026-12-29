import {
  Alert,
  Button,
  NumberInput,
  PasswordInput,
  Select,
  Stepper,
  Switch,
  TextInput,
} from "@mantine/core";
import { ArrowLeft, Check, FlaskConical, LoaderCircle, Trash2, X } from "lucide-react";
import { useCallback, useEffect, useRef, useState } from "react";
import * as api from "./api";
import { integerBounds } from "./config-validation";
import { mergeDraft } from "./draft-merge";
import { configDefaults as defaults } from "./generated/config";
import { useTranslation } from "./i18n";
import type { DraftErrors } from "./node-config";
import {
  draftToConfig,
  draftWildcardCapability,
  effectiveModelMappings,
  hasProviderTelemetry,
  ORINFER_DEFAULT_BASE_URL,
  ORINFER_DEFAULT_HEALTH_PATH,
  recordToDraft,
  shouldClearApiKey,
  validateDraft,
} from "./node-config";
import { PairEditor } from "./PairEditor";
import type {
  KvEventsConfig,
  NodeDraft,
  NodeRecord,
  PreflightResponse,
  ProviderConfig,
  ProviderKind,
} from "./types";
import { DataRow, HelpTip, ProtocolReviewList } from "./ui";

export type EditorState =
  | { mode: "create"; draft: NodeDraft; revision: null }
  | { mode: "edit"; draft: NodeDraft; revision: number };

function numeric(value: string | number): number {
  return typeof value === "number" ? value : Number(value);
}

export function NodeEditor({
  state,
  busy,
  onClose,
  onSave,
  onDirtyChange,
  conflict,
  onResolveConflict,
}: {
  onDirtyChange: (dirty: boolean) => void;
  conflict: NodeRecord | null;
  onResolveConflict: () => void;
  state: EditorState;
  busy: boolean;
  onClose: () => void;
  onSave: (state: EditorState) => Promise<void>;
}) {
  const { t } = useTranslation();
  const errorText = (key?: string) => (key ? t(key) : undefined);
  const [draft, setDraft] = useState(state.draft);
  const [step, setStep] = useState(0);
  const [errors, setErrors] = useState<DraftErrors>({});
  const [checking, setChecking] = useState(false);
  const [preflight, setPreflight] = useState<PreflightResponse | null>(null);
  const [preflightError, setPreflightError] = useState<string | null>(null);
  const [baseDraft, setBaseDraft] = useState(state.draft);
  const [revision, setRevision] = useState(state.revision);
  const pending = useRef<AbortController | null>(null);
  const dirty = JSON.stringify(draft) !== JSON.stringify(baseDraft);
  const remoteDraft = conflict ? recordToDraft(conflict) : null;
  const merged = remoteDraft ? mergeDraft(baseDraft, draft, remoteDraft) : null;
  const isEdit = state.mode === "edit";

  useEffect(() => {
    onDirtyChange(dirty);
  }, [dirty, onDirtyChange]);
  useEffect(() => () => pending.current?.abort(), []);
  useEffect(() => {
    if (!dirty) return;
    const preventLeave = (event: BeforeUnloadEvent) => {
      event.preventDefault();
      event.returnValue = "";
    };
    window.addEventListener("beforeunload", preventLeave);
    return () => window.removeEventListener("beforeunload", preventLeave);
  }, [dirty]);

  const resolveConflict = (keepChanges: boolean) => {
    if (!conflict || !remoteDraft || !merged) return;
    pending.current?.abort();
    setDraft(keepChanges ? merged.draft : remoteDraft);
    setBaseDraft(remoteDraft);
    setRevision(conflict.revision);
    setPreflight(null);
    setPreflightError(null);
    setErrors({});
    setStep(0);
    onResolveConflict();
  };

  const update = useCallback((change: (current: NodeDraft) => NodeDraft) => {
    pending.current?.abort();
    pending.current = null;
    setChecking(false);
    setDraft((current) => change(current));
    setPreflight(null);
    setPreflightError(null);
  }, []);

  const requestClose = () => {
    if (busy) return;
    onClose();
  };

  const validate = () => {
    const validation = validateDraft(draft);
    setErrors(validation);
    if (Object.keys(validation).length === 0) return true;
    const basicFields = ["id", "base_url", "max_concurrency", "weight", "models"];
    if (Object.keys(validation).some((field) => basicFields.includes(field))) setStep(0);
    else setStep(1);
    window.requestAnimationFrame(() =>
      document
        .querySelector<HTMLElement>("[data-invalid='true'] input, input[data-invalid='true']")
        ?.focus(),
    );
    return false;
  };

  const next = () => {
    if (step === 0 && !validate()) return;
    if (step === 1 && !validate()) return;
    setStep((current) => Math.min(2, current + 1));
  };

  const submitSave = () => {
    if (busy || checking || conflict) return;
    if (validate()) void onSave({ ...state, draft, revision } as EditorState);
  };

  const testConnection = async () => {
    if (!validate()) return;
    const controller = new AbortController();
    pending.current?.abort();
    pending.current = controller;
    setChecking(true);
    setPreflight(null);
    setPreflightError(null);
    try {
      const result = await api.preflightNode(
        draftToConfig(draft),
        shouldClearApiKey(draft),
        controller.signal,
      );
      if (!controller.signal.aborted) setPreflight(result);
    } catch (error) {
      if (!controller.signal.aborted)
        setPreflightError(
          error instanceof Error ? error.message : t("editor.connectionTestFailed"),
        );
    } finally {
      if (pending.current === controller) {
        pending.current = null;
        setChecking(false);
      }
    }
  };

  const setProvider = (kind: ProviderKind | null) => {
    if (!kind) return;
    update((current) => {
      let baseUrl = current.base_url;
      let healthPath = current.health_path;
      if (!isEdit) {
        if (kind === "orinfer") {
          if (baseUrl === defaults.editor.base_url) baseUrl = ORINFER_DEFAULT_BASE_URL;
          if (healthPath === defaults.editor.health_path) healthPath = ORINFER_DEFAULT_HEALTH_PATH;
        } else if (current.provider.type === "orinfer") {
          if (baseUrl === ORINFER_DEFAULT_BASE_URL) baseUrl = defaults.editor.base_url;
          if (healthPath === ORINFER_DEFAULT_HEALTH_PATH) healthPath = defaults.editor.health_path;
        }
      }
      return {
        ...current,
        base_url: baseUrl,
        health_path: healthPath,
        provider: {
          ...current.provider,
          type: kind,
          kv_events: kind === "vllm" ? current.provider.kv_events : null,
        },
      };
    });
  };

  const toggleKv = () =>
    update((current) => ({
      ...current,
      provider: {
        ...current.provider,
        kv_events: current.provider.kv_events
          ? null
          : {
              ...structuredClone(defaults.kv_events),
            },
      },
    }));

  const updateProvider = <K extends keyof ProviderConfig>(key: K, value: ProviderConfig[K]) =>
    update((current) => ({
      ...current,
      provider: { ...current.provider, [key]: value },
    }));

  const updateKv = <K extends keyof KvEventsConfig>(key: K, value: KvEventsConfig[K]) =>
    update((current) => ({
      ...current,
      provider: {
        ...current.provider,
        kv_events: current.provider.kv_events
          ? { ...current.provider.kv_events, [key]: value }
          : null,
      },
    }));

  return (
    <div className="editor-page page-frame">
      <button className="breadcrumb-button" type="button" disabled={busy} onClick={requestClose}>
        <ArrowLeft size={15} /> {t("editor.back")}
      </button>
      <header className="editor-header">
        <h1>
          {state.mode === "create" ? t("editor.addTitle") : t("editor.editTitle", { id: draft.id })}
        </h1>
      </header>

      <Stepper
        active={step}
        onStepClick={(nextStep) => {
          if (busy) return;
          if (isEdit || nextStep < step) setStep(nextStep);
        }}
        allowNextStepsSelect={isEdit}
        className="node-stepper"
        size="sm"
      >
        <Stepper.Step label={t("editor.stepBasic")} />
        <Stepper.Step label={t("editor.stepAdvanced")} />
        <Stepper.Step label={t("editor.stepReview")} />
      </Stepper>

      <form
        className="wizard-form"
        noValidate
        onSubmit={(event) => {
          event.preventDefault();
          if (busy || checking) return;
          if (step < 2) next();
          else submitSave();
        }}
      >
        <fieldset className="wizard-content" disabled={busy}>
          {conflict && (
            <Alert color="amber" title={t("editor.conflictTitle")} m="md">
              <p>
                {t("editor.conflictDescription", { before: revision, after: conflict.revision })}
              </p>
              {merged?.conflicts.length ? (
                <p>{t("editor.conflictFields", { fields: merged.conflicts.join(", ") })}</p>
              ) : (
                <p>{t("editor.conflictNoOverlap")}</p>
              )}
              <div className="conflict-actions">
                <Button variant="default" onClick={() => resolveConflict(false)}>
                  {t("editor.reloadLatest")}
                </Button>
                <Button onClick={() => resolveConflict(true)}>{t("editor.keepChanges")}</Button>
              </div>
            </Alert>
          )}
          {step === 0 && (
            <>
              <section className="wizard-section">
                <div className="section-title">
                  <h2>{t("editor.basicInformation")}</h2>
                  <HelpTip subject={t("editor.basicInformation")}>
                    <p>
                      {t("editor.nodeId")}: {t("editor.nodeIdDescription")}
                    </p>
                    <p>
                      {t("editor.baseUrl")}: {t("editor.baseUrlDescription")}
                    </p>
                    <p>
                      {t("editor.schedulingWeight")}: {t("editor.weightDescription")}
                    </p>
                  </HelpTip>
                </div>
                <div className="wizard-grid">
                  <TextInput
                    label={t("editor.nodeId")}
                    required
                    disabled={isEdit}
                    value={draft.id}
                    error={errorText(errors.id)}
                    onChange={(event) =>
                      update((current) => ({ ...current, id: event.target.value }))
                    }
                  />
                  <TextInput
                    label={t("editor.baseUrl")}
                    required
                    value={draft.base_url}
                    error={errorText(errors.base_url)}
                    onChange={(event) =>
                      update((current) => ({ ...current, base_url: event.target.value }))
                    }
                  />
                  <Select
                    label={t("editor.provider")}
                    required
                    data={[
                      { value: "vllm", label: "vLLM 0.25+" },
                      { value: "orinfer", label: "Orinfer" },
                      { value: "openai", label: t("upstreams.openaiCompatible") },
                    ]}
                    value={draft.provider.type}
                    onChange={(value) => setProvider(value as ProviderKind | null)}
                  />
                  <NumberInput
                    label={t("editor.maxConcurrency")}
                    required
                    {...integerBounds("max_concurrency")}
                    value={draft.max_concurrency}
                    error={errorText(errors.max_concurrency)}
                    onChange={(value) =>
                      update((current) => ({ ...current, max_concurrency: numeric(value) }))
                    }
                  />
                  <NumberInput
                    label={t("editor.schedulingWeight")}
                    required
                    step={0.05}
                    value={draft.weight}
                    error={errorText(errors.weight)}
                    onChange={(value) =>
                      update((current) => ({ ...current, weight: numeric(value) }))
                    }
                  />
                </div>
              </section>
              <section className="wizard-section">
                <div className="section-title">
                  <h2>{t("editor.modelMappings")}</h2>
                  <span>
                    {t("editor.configuredCount", {
                      count: draft.models.filter((row) => row.key && row.value).length,
                    })}
                  </span>
                </div>
                <PairEditor
                  inherited={draftWildcardCapability(draft)}
                  rows={draft.models}
                  error={errors.models}
                  keyLabel={t("editor.publicModel")}
                  valueLabel={t("editor.upstreamModel")}
                  onChange={(models) => update((current) => ({ ...current, models }))}
                />
              </section>
            </>
          )}

          {step === 1 && (
            <>
              <section className="wizard-section">
                <div className="section-title">
                  <h2>{t("editor.healthTelemetry")}</h2>
                </div>
                <div className="wizard-grid two-columns">
                  <TextInput
                    label={t("editor.healthPath")}
                    value={draft.health_path}
                    error={errorText(errors.health_path)}
                    onChange={(event) =>
                      update((current) => ({ ...current, health_path: event.target.value }))
                    }
                  />
                  {draft.provider.type === "vllm" && (
                    <TextInput
                      label={t("editor.versionPath")}
                      value={draft.provider.version_path}
                      error={errorText(errors.version_path)}
                      onChange={(event) => updateProvider("version_path", event.target.value)}
                    />
                  )}
                  {hasProviderTelemetry(draft.provider.type) && (
                    <>
                      <TextInput
                        label={t("editor.metricsPath")}
                        value={draft.provider.metrics_path}
                        error={errorText(errors.metrics_path)}
                        onChange={(event) => updateProvider("metrics_path", event.target.value)}
                      />
                      {draft.provider.type === "vllm" && (
                        <TextInput
                          label={t("editor.tokenizePath")}
                          value={draft.provider.tokenize_path}
                          error={errorText(errors.tokenize_path)}
                          onChange={(event) => updateProvider("tokenize_path", event.target.value)}
                        />
                      )}
                      <NumberInput
                        label={t("editor.monitorInterval")}
                        {...integerBounds("provider.monitor_interval_ms")}
                        value={draft.provider.monitor_interval_ms}
                        error={errorText(errors.monitor_interval_ms)}
                        onChange={(value) => updateProvider("monitor_interval_ms", numeric(value))}
                      />
                      <NumberInput
                        label={t("editor.requestTimeout")}
                        {...integerBounds("provider.request_timeout_ms")}
                        value={draft.provider.request_timeout_ms}
                        error={errorText(errors.request_timeout_ms)}
                        onChange={(value) => updateProvider("request_timeout_ms", numeric(value))}
                      />
                      <NumberInput
                        label={t("editor.telemetryStale")}
                        {...integerBounds("provider.telemetry_stale_ms")}
                        value={draft.provider.telemetry_stale_ms}
                        error={errorText(errors.telemetry_stale_ms)}
                        onChange={(value) => updateProvider("telemetry_stale_ms", numeric(value))}
                      />
                      <NumberInput
                        label={t("editor.waitingWatermark")}
                        {...integerBounds("provider.waiting_threshold")}
                        value={draft.provider.waiting_threshold}
                        error={errorText(errors.waiting_threshold)}
                        onChange={(value) => updateProvider("waiting_threshold", numeric(value))}
                      />
                      {draft.provider.type === "vllm" && (
                        <NumberInput
                          label={t("editor.tokenizeEntries")}
                          {...integerBounds("provider.tokenize_cache_entries")}
                          allowDecimal={false}
                          value={draft.provider.tokenize_cache_entries}
                          error={errorText(errors.tokenize_cache_entries)}
                          onChange={(value) =>
                            updateProvider("tokenize_cache_entries", numeric(value))
                          }
                        />
                      )}
                    </>
                  )}
                </div>
              </section>

              <section className="wizard-section">
                <div className="section-title">
                  <h2>{t("editor.credentials")}</h2>
                  <span>
                    {draft.api_key.trim() || draft.preserve_api_key
                      ? t("editor.databaseKey")
                      : draft.api_key_env
                        ? t("editor.environmentKey")
                        : t("editor.noBearerKey")}
                  </span>
                </div>
                <div className="credential-editor">
                  <PasswordInput
                    label={t("editor.bearerKey")}
                    autoComplete="new-password"
                    placeholder={
                      draft.preserve_api_key ? t("editor.storedKey") : t("common.optional")
                    }
                    value={draft.api_key}
                    onChange={(event) => {
                      const value = event.currentTarget.value;
                      update((current) => ({
                        ...current,
                        api_key: value,
                      }));
                    }}
                  />
                  {draft.preserve_api_key && (
                    <Button
                      variant="default"
                      color="red"
                      leftSection={<Trash2 size={14} />}
                      onClick={() =>
                        update((current) => ({ ...current, api_key: "", preserve_api_key: false }))
                      }
                    >
                      {t("editor.removeKey")}
                    </Button>
                  )}
                  {draft.api_key_env && (
                    <div className="legacy-credential">
                      <span>{t("editor.environmentFallback")}</span>
                      <strong>{draft.api_key_env}</strong>
                      <Button
                        variant="subtle"
                        color="gray"
                        px={6}
                        aria-label={t("editor.removeEnvironment")}
                        onClick={() => update((current) => ({ ...current, api_key_env: null }))}
                      >
                        <Trash2 size={14} />
                      </Button>
                    </div>
                  )}
                </div>
              </section>

              {draft.provider.type === "vllm" && (
                <section className="wizard-section">
                  <div className="switch-heading">
                    <div>
                      <div className="heading-with-help">
                        <h2>{t("editor.kvEvents")}</h2>
                        <HelpTip subject={t("editor.kvEvents")}>
                          {t("editor.kvDescription")}
                        </HelpTip>
                      </div>
                    </div>
                    <Switch
                      aria-label={t("editor.enableKv")}
                      checked={draft.provider.kv_events !== null}
                      onChange={toggleKv}
                    />
                  </div>
                  {draft.provider.kv_events && (
                    <div className="wizard-grid two-columns">
                      <TextInput
                        label={t("editor.publisherEndpoint")}
                        value={draft.provider.kv_events.endpoint}
                        error={errorText(errors.kv_endpoint)}
                        onChange={(event) => updateKv("endpoint", event.target.value)}
                      />
                      <TextInput
                        label={t("editor.replayEndpoint")}
                        value={draft.provider.kv_events.replay_endpoint ?? ""}
                        error={errorText(errors.kv_replay_endpoint)}
                        onChange={(event) =>
                          updateKv("replay_endpoint", event.target.value || null)
                        }
                      />
                      <TextInput
                        label={t("editor.topic")}
                        value={draft.provider.kv_events.topic}
                        onChange={(event) => updateKv("topic", event.target.value)}
                      />
                      <NumberInput
                        label={t("editor.reconnect")}
                        {...integerBounds("provider.kv_events.reconnect_ms")}
                        value={draft.provider.kv_events.reconnect_ms}
                        error={errorText(errors.kv_reconnect_ms)}
                        onChange={(value) => updateKv("reconnect_ms", numeric(value))}
                      />
                      <NumberInput
                        label={t("editor.maxBlocks")}
                        {...integerBounds("provider.kv_events.max_blocks")}
                        value={draft.provider.kv_events.max_blocks}
                        error={errorText(errors.kv_max_blocks)}
                        onChange={(value) => updateKv("max_blocks", numeric(value))}
                      />
                      <NumberInput
                        label={t("editor.directoryBytes")}
                        {...integerBounds("provider.kv_events.max_directory_bytes")}
                        value={draft.provider.kv_events.max_directory_bytes}
                        error={errorText(errors.kv_max_directory_bytes)}
                        onChange={(value) => updateKv("max_directory_bytes", numeric(value))}
                      />
                      <NumberInput
                        label={t("editor.maxEventBytes")}
                        {...integerBounds("provider.kv_events.max_event_bytes")}
                        value={draft.provider.kv_events.max_event_bytes}
                        error={errorText(errors.kv_max_event_bytes)}
                        onChange={(value) => updateKv("max_event_bytes", numeric(value))}
                      />
                    </div>
                  )}
                </section>
              )}

              <section className="wizard-section compact-section">
                <div className="switch-heading">
                  <div>
                    <div className="heading-with-help">
                      <h2>{t("editor.startDraining")}</h2>
                      <HelpTip subject={t("editor.startDraining")}>
                        {t("editor.startDrainingDescription")}
                      </HelpTip>
                    </div>
                  </div>
                  <Switch
                    aria-label={t("editor.startDrainingLabel")}
                    checked={draft.draining}
                    onChange={(event) =>
                      update((current) => ({ ...current, draining: event.currentTarget.checked }))
                    }
                  />
                </div>
              </section>
            </>
          )}

          {step === 2 && (
            <section className="wizard-section review-section">
              <div className="section-title">
                <h2>{t("editor.reviewConfiguration")}</h2>
              </div>
              <div className="review-grid">
                <DataRow className="review-row" label={t("editor.nodeId")} value={draft.id} />
                <DataRow
                  className="review-row"
                  label={t("editor.baseUrl")}
                  value={draft.base_url}
                />
                <DataRow
                  className="review-row"
                  label={t("editor.provider")}
                  value={
                    draft.provider.type === "vllm"
                      ? "vLLM 0.25+"
                      : draft.provider.type === "orinfer"
                        ? "Orinfer"
                        : t("upstreams.openaiCompatible")
                  }
                />
                <DataRow
                  className="review-row"
                  label={t("editor.maxConcurrency")}
                  value={draft.max_concurrency}
                />
                <DataRow
                  className="review-row"
                  label={t("editor.schedulingWeight")}
                  value={draft.weight}
                />
                <DataRow
                  className="review-row"
                  label={t("editor.modelMappings")}
                  value={draft.models.filter((row) => row.key && row.value).length}
                />
                <ProtocolReviewList mappings={effectiveModelMappings(draftToConfig(draft))} />
                <DataRow
                  className="review-row"
                  label={t("editor.healthPath")}
                  value={draft.health_path}
                />
                <DataRow
                  className="review-row"
                  label={t("editor.bearerCredential")}
                  value={
                    draft.api_key.trim() || draft.preserve_api_key || draft.api_key_env
                      ? t("common.configured")
                      : t("common.notConfigured")
                  }
                />
                <DataRow
                  className="review-row"
                  label={t("editor.lifecycle")}
                  value={draft.draining ? t("overview.draining") : t("editor.serving")}
                />
              </div>
            </section>
          )}

          {(preflight || preflightError) && (
            <Alert
              className="preflight-alert"
              icon={preflight ? <Check size={16} /> : <X size={16} />}
              color={preflight ? "green" : "red"}
              title={preflight ? t("editor.connectionVerified") : t("editor.connectionFailed")}
            >
              {preflight ? (
                <>
                  <p>
                    {t("editor.connectionPassed", {
                      provider:
                        preflight.runtime.provider === "vllm"
                          ? "vLLM"
                          : preflight.runtime.provider === "orinfer"
                            ? "Orinfer"
                            : "OpenAI-compatible",
                    })}
                  </p>
                  <div className="preflight-checks">
                    <span className="preflight-check-pill">
                      <Check size={12} /> {t("editor.checkConfig")}
                    </span>
                    <span className="preflight-check-pill">
                      <Check size={12} /> {t("editor.checkProvider")}
                      {preflight.runtime.provider_version
                        ? ` (${preflight.runtime.provider_version})`
                        : ""}
                    </span>
                    <span className="preflight-check-pill">
                      <Check size={12} /> {t("editor.checkHealth")}
                    </span>
                  </div>
                </>
              ) : (
                preflightError
              )}
            </Alert>
          )}
        </fieldset>

        <footer className="wizard-footer">
          <Button
            variant="default"
            leftSection={
              checking ? <LoaderCircle className="spin" size={15} /> : <FlaskConical size={15} />
            }
            disabled={busy || checking}
            onClick={() => void testConnection()}
          >
            {t("editor.testConnection")}
          </Button>
          <span className="footer-spacer" />
          <Button
            variant="default"
            disabled={busy || checking}
            onClick={step === 0 ? requestClose : () => setStep((current) => current - 1)}
          >
            {step === 0 ? t("common.cancel") : t("common.back")}
          </Button>
          {isEdit && step < 2 && (
            <Button
              variant="light"
              disabled={busy || checking || Boolean(conflict)}
              leftSection={busy ? <LoaderCircle className="spin" size={15} /> : <Check size={15} />}
              onClick={submitSave}
            >
              {t("editor.saveChanges")}
            </Button>
          )}
          <Button
            type="submit"
            disabled={busy || checking || Boolean(conflict)}
            leftSection={
              busy ? (
                <LoaderCircle className="spin" size={15} />
              ) : step === 2 ? (
                <Check size={15} />
              ) : undefined
            }
          >
            {step === 2
              ? isEdit
                ? t("editor.saveChanges")
                : t("upstreams.addNode")
              : t("common.next")}
          </Button>
        </footer>
      </form>
    </div>
  );
}
