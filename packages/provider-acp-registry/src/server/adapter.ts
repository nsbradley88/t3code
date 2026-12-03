import {
  extractClaudeSubagentUpdate,
  extractClaudeSubagentSessionEvent,
  isClaudeProvisionalSubagentTool,
} from "./claudeAcp.ts";
import {
  normalizeDevinSessionUpdate,
  normalizeDevinToolCall,
  extractDevinSubagentUpdate,
  devinAnswerablePermissionOptions,
} from "./devinAcp.ts";
import { extractDroidElicitationForm } from "./droidAcp.ts";
import { makeKimiPromptOutcomeWatch } from "./kimiAcp.ts";
import { extractOmpElicitationForm } from "./ompAcp.ts";
import { extractOpenCodeElicitationForm } from "./opencodeAcp.ts";
import {
  copilotClientCapabilitiesMeta,
  extractCopilotSubagentUpdate,
  isCopilotLostSessionError,
  makeCopilotSubagentRouting,
} from "./copilotAcp.ts";
import { copilotProposedPlanFilePath, copilotRuntimeModeForSessionMode } from "./copilotModes.ts";
import { prefersHttpMcpTransport } from "./mcpTransport.ts";
import { defaultInstanceIdForDriver, ProviderDriverKind } from "@t3tools/contracts";
import { readCustomModelEntries } from "@t3tools/shared/model";
import { AcpRegistrySettings } from "../settings.ts";
import * as HostProcess from "@t3tools/shared/HostProcess";
import { resolveSelfInvocation, type SelfInvocation } from "@t3tools/shared/nodeRuntime";
import * as SecureRandom from "effect/crypto/SecureRandom";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Path from "effect/Path";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Schema from "effect/Schema";
import type * as Scope from "effect/Scope";
import * as ChildProcessSpawner from "effect/process/ChildProcessSpawner";
import type * as EffectAcpSchema from "effect-acp/compat";
import * as EffectAcpErrors from "effect-acp/errors";

import * as McpProviderSessions from "@t3tools/provider-core/server/McpProviderSessions";
import {
  makeCopilotSdkAdapterV2,
  CopilotSdkSpawnError,
  type CopilotSdkCommandInfo,
} from "./copilotSdk/adapter.ts";
import { copilotSdkTransportDisabled, withCopilotSdkTransport } from "./copilotSdk/transport.ts";
import * as ProviderContinuationRequests from "@t3tools/provider-core/server/ProviderContinuationRequests";
import * as ProviderHost from "@t3tools/provider-core/server/ProviderHost";
import {
  acpRegistryLiveCatalogKey,
  normalizeAcpRegistryCommands,
  normalizeAcpRegistryLiveConfiguration,
  normalizeAcpRegistryWebUrl,
} from "./probe.ts";
import * as AcpRegistrySupport from "./AcpRegistrySupport.ts";
import * as AcpRegistryRuntimeCoordinator from "./AcpRegistryRuntimeCoordinator.ts";
import * as AcpSessionRuntime from "@t3tools/provider-acp/server/AcpSessionRuntime";
import { makeAcpNativeLoggerFactory } from "@t3tools/provider-acp/server/nativeLogging";
import * as ProviderEventLoggers from "@t3tools/provider-core/server/ProviderEventLoggers";
import { mergeProviderInstanceEnvironment } from "@t3tools/provider-core/server/instanceEnvironment";
import * as IdAllocator from "@t3tools/provider-core/server/IdAllocator";
import { makeProviderFailure } from "@t3tools/provider-core/server/failure";
import {
  ProviderAdapterDriverCreateError,
  type ProviderAdapterDriver,
  type ProviderAdapterDriverCreateInput,
} from "@t3tools/provider-core/server/adapterDriver";
import {
  AcpProviderCapabilitiesV2,
  makeAcpAdapterV2,
  type AcpAdapterV2ExtensionContext,
  type AcpAdapterV2Flavor,
  type AcpAdapterV2RuntimeInput,
} from "@t3tools/provider-acp/server/adapter";

export const ACP_REGISTRY_PROVIDER = ProviderDriverKind.make("acpRegistry");
export const ACP_REGISTRY_DEFAULT_INSTANCE_ID = defaultInstanceIdForDriver(ACP_REGISTRY_PROVIDER);

const isAcpRequestError = Schema.is(EffectAcpErrors.AcpRequestError);

export interface AcpRegistryAdapterV2Options {
  readonly driverKind?: ProviderDriverKind;
  readonly instanceId: Parameters<typeof makeAcpAdapterV2>[0]["instanceId"];
  readonly settings: AcpRegistrySettings;
  readonly environment: NodeJS.ProcessEnv;
  readonly selfInvocation: SelfInvocation;
  readonly nativeLogging?: Parameters<typeof makeAcpAdapterV2>[0]["nativeLogging"];
  readonly makeRuntime?: (
    input: AcpAdapterV2RuntimeInput,
  ) => Effect.Effect<
    AcpSessionRuntime.AcpSessionRuntime["Service"],
    EffectAcpErrors.AcpError,
    ChildProcessSpawner.ChildProcessSpawner | SecureRandom.SecureRandom | Scope.Scope
  >;
  readonly continuationRequests?: Parameters<typeof makeAcpAdapterV2>[0]["continuationRequests"];
  readonly assertComplete?: Effect.Effect<void, EffectAcpErrors.AcpError>;
}

// Mistral Vibe's application rate-limit code, outside ACP.
const MISTRAL_VIBE_RATE_LIMITED = -31001;

const MistralVibeSessionRetrying = Schema.Struct({
  sessionId: Schema.String,
  category: Schema.Literals(["rate_limited", "server_error", "timed_out", "connection", "unknown"]),
  detail: Schema.String,
});

/** Mistral Vibe (v2.25.5) reports SDK backoff through this ACP extension. */
export function registerMistralVibeAcpExtensions(context: AcpAdapterV2ExtensionContext) {
  return context.runtime.handleExtNotification(
    "_session/retrying",
    MistralVibeSessionRetrying,
    (notice) =>
      context.reportProviderRetry({
        sessionId: notice.sessionId,
        failure: makeProviderFailure({
          message: notice.detail,
          class:
            notice.category === "rate_limited"
              ? "usage_limit"
              : notice.category === "unknown"
                ? "provider_error"
                : "transport_error",
          retryable: true,
        }),
      }),
  );
}

export function acpRegistryPromptFailure(agentId: string, cause: unknown) {
  return makeProviderFailure({
    cause,
    ...(isAcpRequestError(cause)
      ? {
          message: cause.errorMessage,
          code: String(cause.code),
          class:
            agentId === "mistral-vibe" && cause.code === MISTRAL_VIBE_RATE_LIMITED
              ? ("usage_limit" as const)
              : ("provider_error" as const),
        }
      : { class: "provider_error" as const }),
  });
}

function makeAcpRegistryRuntime(
  options: AcpRegistryAdapterV2Options,
  catalog: AcpRegistrySupport.AcpRegistryCatalog["Service"],
) {
  return (
    input: AcpAdapterV2RuntimeInput,
  ): Effect.Effect<
    AcpSessionRuntime.AcpSessionRuntime["Service"],
    EffectAcpErrors.AcpError,
    ChildProcessSpawner.ChildProcessSpawner | SecureRandom.SecureRandom | Scope.Scope
  > =>
    Effect.gen(function* () {
      const { processEnvironment, ...runtimeInput } = input;
      const resolved = yield* catalog
        .resolve(options.settings, input.cwd, options.environment)
        .pipe(
          Effect.mapError(
            (cause) =>
              new EffectAcpErrors.AcpSpawnError({
                command: options.settings.agentId || ACP_REGISTRY_PROVIDER,
                cause,
              }),
          ),
        );
      const context = yield* Layer.build(
        AcpSessionRuntime.layer({
          ...runtimeInput,
          spawn:
            processEnvironment === undefined
              ? resolved.spawn
              : {
                  ...resolved.spawn,
                  env: { ...resolved.spawn.env, ...processEnvironment },
                },
          ...(options.settings.authMethodId ? { authMethodId: options.settings.authMethodId } : {}),
          customModels: readCustomModelEntries(options.settings.customModels).map(
            (entry) => entry.slug,
          ),
        }),
      );
      return yield* Effect.service(AcpSessionRuntime.AcpSessionRuntime).pipe(
        Effect.provide(context),
      );
    });
}

const isHermes = (
  initializeResult: AcpSessionRuntime.AcpSessionRuntimeStartResult["initializeResult"],
) => initializeResult.agentInfo?.name === "hermes-agent";

export const makeAcpRegistryAdapterV2 = Effect.fn("makeAcpRegistryAdapterV2")(function* (
  options: AcpRegistryAdapterV2Options,
) {
  const catalog = yield* AcpRegistrySupport.AcpRegistryCatalog;
  const runtimeCoordinator = Option.getOrUndefined(
    yield* Effect.serviceOption(AcpRegistryRuntimeCoordinator.AcpRegistryRuntimeCoordinator),
  );
  const registryAgentId = options.settings.source === "local" ? "" : options.settings.agentId;
  const startupKey =
    options.settings.source === "local" ? `local:${options.instanceId}` : registryAgentId;
  const isDevin = registryAgentId === "devin";
  const isAntigravityCli =
    options.settings.source === "local" &&
    /^(?:agy|antigravity)(?:\.(?:exe|cmd|bat))?$/i.test(
      options.settings.commandPath.split(/[\\/]/).pop() ?? "",
    );
  const isOmp =
    options.settings.source === "local" &&
    /^omp(\.exe|\.cmd)?$/i.test(options.settings.commandPath.split(/[\\/]/).pop() ?? "");
  const isOpenCode =
    registryAgentId === "opencode" ||
    registryAgentId === "opencode-v2" ||
    (options.settings.source === "local" &&
      /^opencode(?:-v2)?(\.exe|\.cmd)?$/i.test(
        options.settings.commandPath.split(/[\\/]/).pop() ?? "",
      ));
  // Local installs launch the `copilot` binary directly with no registry id.
  const isCopilot =
    options.driverKind === "copilot" ||
    registryAgentId === "github-copilot-cli" ||
    (options.settings.source === "local" &&
      /^copilot(\.exe|\.cmd)?$/i.test(options.settings.commandPath.split(/[\\/]/).pop() ?? ""));
  const isKimi =
    registryAgentId === "kimi-code" ||
    (options.settings.source === "local" &&
      /^kimi(\.exe|\.cmd)?$/i.test(options.settings.commandPath.split(/[\\/]/).pop() ?? ""));
  const isClaude =
    registryAgentId === "claude-acp" ||
    (options.settings.source === "local" &&
      /^claude-agent-acp(\.exe|\.cmd)?$/i.test(
        options.settings.commandPath.split(/[\\/]/).pop() ?? "",
      ));
  const isDroid =
    registryAgentId === "factory-droid" ||
    (options.settings.source === "local" &&
      /^(?:factory-)?droid(\.exe|\.cmd)?$/i.test(
        options.settings.commandPath.split(/[\\/]/).pop() ?? "",
      ));
  const isGlm =
    registryAgentId === "glm-acp-agent" ||
    (options.settings.source === "local" &&
      /^glm(?:-acp-agent)?(\.exe|\.cmd)?$/i.test(
        options.settings.commandPath.split(/[\\/]/).pop() ?? "",
      ));
  const isVibe =
    registryAgentId === "mistral-vibe" ||
    (options.settings.source === "local" &&
      /^(?:mistral-)?vibe(?:-acp)?(\.exe|\.cmd)?$/i.test(
        options.settings.commandPath.split(/[\\/]/).pop() ?? "",
      ));
  const runtimeOptions = isClaude
    ? {
        ...options,
        environment: {
          ...options.environment,
          CLAUDE_AGENT_ACP_EXPERIMENTAL_V2:
            options.environment.CLAUDE_AGENT_ACP_EXPERIMENTAL_V2 ?? "1",
        },
      }
    : options;
  const watchKimiPromptOutcome = isKimi
    ? yield* makeKimiPromptOutcomeWatch(options.environment.KIMI_CODE_HOME)
    : undefined;
  const copilotRouting = isCopilot ? makeCopilotSubagentRouting() : undefined;
  // Copilot CLI 1.0.105 rejects stdio MCP servers from the client, and Command Code cannot
  // start the stdio bridge on Windows (it spawns MCP commands through cmd.exe, which splits
  // the unquoted "T3 Code (Beta).exe" path). Both take T3's MCP endpoint over ACP HTTP.
  const useHttpMcpServers =
    copilotRouting !== undefined || prefersHttpMcpTransport(options.settings);
  const flavor: AcpAdapterV2Flavor = {
    driver: options.driverKind ?? ACP_REGISTRY_PROVIDER,
    // Copilot ACP has no mid-turn input or per-subagent stop (1.0.109); cancelling a prompt,
    // which a second session/prompt also does, kills the background agents it started.
    capabilities: isCopilot
      ? {
          ...AcpProviderCapabilitiesV2,
          turns: { ...AcpProviderCapabilitiesV2.turns, supportsSteeringByInterruptRestart: false },
          subagents: {
            ...AcpProviderCapabilitiesV2.subagents,
            supportsSubagents: true,
            emitsSubagentLifecycle: true,
          },
          planning: { ...AcpProviderCapabilitiesV2.planning, emitsProposedPlan: true },
        }
      : AcpProviderCapabilitiesV2,
    customModels: readCustomModelEntries(options.settings.customModels).map((entry) => entry.slug),
    compactViaAdvertisedCommand: true,
    ...(isAntigravityCli
      ? { wakeOnDetachedRequest: true, replyEndsWithUsageUpdate: true, deferMcpTools: "proxy" }
      : {}),
    promptFailure: (cause) =>
      acpRegistryPromptFailure(isVibe ? "mistral-vibe" : registryAgentId, cause),
    ...(isDroid
      ? { extractElicitationForm: extractDroidElicitationForm }
      : isOmp
        ? { extractElicitationForm: extractOmpElicitationForm }
        : isOpenCode
          ? { extractElicitationForm: extractOpenCodeElicitationForm }
          : {}),
    // glm-acp-agent is the one agent whose per-turn usage a live probe has verified.
    ...(isGlm ? { reportsPerTurnPromptUsage: true } : {}),
    ...(watchKimiPromptOutcome === undefined
      ? {}
      : {
          watchPromptOutcome: (sessionId: string) =>
            Effect.map(
              watchKimiPromptOutcome(sessionId),
              (check) => (result: EffectAcpSchema.PromptResponse) =>
                Effect.map(check(result), (failure) =>
                  failure === undefined
                    ? undefined
                    : { failure, threadDisposition: "reusable" as const },
                ),
            ),
        }),
    ...(isVibe ? { registerExtensions: registerMistralVibeAcpExtensions } : {}),
    ...(isClaude
      ? {
          followAgentWorkState: true,
          extractSubagentUpdate: extractClaudeSubagentUpdate,
          isProvisionalSubagentTool: isClaudeProvisionalSubagentTool,
          extractSubagentSessionEvent: extractClaudeSubagentSessionEvent,
        }
      : {}),
    // Hermes replies on the root session when a background process it started exits; no
    // prompt response follows, so the continuation ends on the deferred-finalize debounce.
    // Hermes is not in the public registry and may run through a wrapper, so only its
    // initialize reply identifies it. agy does the same and is known by its command.
    enablePostSettleContinuation: (initializeResult) =>
      isAntigravityCli || isHermes(initializeResult),
    deferFinalizeForBackgroundWork: (initializeResult) =>
      isAntigravityCli || isHermes(initializeResult),
    ...(isDevin
      ? {
          clientCapabilitiesMeta: {
            "cognition.ai/subagentSupport": true,
            "cognition.ai/messageGrouping": true,
          },
          normalizeSessionUpdate: normalizeDevinSessionUpdate,
          normalizeToolCall: normalizeDevinToolCall,
          extractSubagentUpdate: extractDevinSubagentUpdate,
          answerablePermissionOptions: devinAnswerablePermissionOptions,
        }
      : {}),
    ...(copilotRouting === undefined
      ? {}
      : {
          clientCapabilitiesMeta: copilotClientCapabilitiesMeta,
          deferMcpTools: true,
          registerExtensions: copilotRouting.registerExtensions,
          normalizeSessionUpdate: copilotRouting.normalizeSessionUpdate,
          extractSubagentUpdate: extractCopilotSubagentUpdate,
          restartRuntimeAfterPromptError: isCopilotLostSessionError,
          // A finished background agent wakes the root after assistant.idle settled the run.
          enablePostSettleContinuation: true,
          // session/new reports a built-in default, not the model Copilot runs (github/copilot-cli#5363).
          alwaysSetModel: true,
        }),
    mcpOverHttp: useHttpMcpServers,
    ...(isCopilot
      ? {
          runtimeModeForSessionMode: copilotRuntimeModeForSessionMode,
          proposedPlanFilePath: copilotProposedPlanFilePath,
        }
      : {}),
    makeRuntime: options.makeRuntime ?? makeAcpRegistryRuntime(runtimeOptions, catalog),
    ...(runtimeCoordinator === undefined
      ? {}
      : {
          onAvailableCommandsUpdate: (commands) =>
            runtimeCoordinator.publishAvailableCommands(
              options.instanceId,
              normalizeAcpRegistryCommands(commands),
            ),
          // A new Copilot session starts at its own effort, not the one the composer shows.
          ...(isCopilot
            ? {
                unsetOptionDefaults: runtimeCoordinator
                  .getLiveConfiguration(options.instanceId)
                  .pipe(
                    Effect.map(
                      Option.match({
                        onNone: () => [],
                        onSome: ({ configOptions }) =>
                          configOptions.flatMap((descriptor) =>
                            descriptor.type === "select" &&
                            descriptor.role === "reasoning" &&
                            descriptor.currentValue !== undefined
                              ? [{ id: descriptor.id, value: descriptor.currentValue }]
                              : [],
                          ),
                      }),
                    ),
                  ),
              }
            : {}),
          onSessionConfigurationUpdate: (configOptions, modeState, modelState, updateOptions) => {
            const normalized = normalizeAcpRegistryLiveConfiguration(
              configOptions,
              modeState,
              modelState,
            );
            const catalogKey = acpRegistryLiveCatalogKey(normalized);
            const includeCatalog =
              catalogKey.length > 0 && catalogKey !== updateOptions?.lastCatalogKey;
            const published = includeCatalog
              ? normalized
              : normalizeAcpRegistryLiveConfiguration(configOptions, modeState, modelState, {
                  includeCatalog: false,
                });
            return runtimeCoordinator
              .publishLiveConfiguration(options.instanceId, published)
              .pipe(Effect.as(catalogKey.length > 0 ? catalogKey : null));
          },
          onUrlElicitation: ({ elicitationId, url, message }) => {
            const normalizedUrl = normalizeAcpRegistryWebUrl(url);
            if (normalizedUrl === undefined || elicitationId.trim().length === 0) {
              return Effect.succeed(false);
            }
            return runtimeCoordinator.requestUrlAuthentication(options.instanceId, {
              elicitationId: elicitationId.trim().slice(0, 256),
              url: normalizedUrl,
              message: message.trim().slice(0, 1_024),
            });
          },
          withRuntimeStartup: <A, E, R>(effect: Effect.Effect<A, E, R>) =>
            runtimeCoordinator.withForegroundStartup(startupKey, effect),
        }),
    ...(options.assertComplete === undefined ? {} : { assertComplete: options.assertComplete }),
  };
  return yield* makeAcpAdapterV2({
    instanceId: options.instanceId,
    flavor,
    selfInvocation: options.selfInvocation,
    ...(options.continuationRequests === undefined
      ? {}
      : { continuationRequests: options.continuationRequests }),
    // Devin runs commands through client terminals and has no ask mode over ACP to fall back on.
    ...(isDevin
      ? {
          clientTerminals: {
            environment: options.environment,
            shellCommands: true,
          },
        }
      : {}),
    ...(options.nativeLogging === undefined ? {} : { nativeLogging: options.nativeLogging }),
  });
});

export type AcpRegistryAdapterV2DriverEnv =
  | ChildProcessSpawner.ChildProcessSpawner
  | SecureRandom.SecureRandom
  | FileSystem.FileSystem
  | AcpRegistrySupport.AcpRegistryCatalog
  | IdAllocator.IdAllocatorV2
  | Path.Path
  | McpProviderSessions.McpProviderSessions
  | ProviderEventLoggers.ProviderEventLoggers
  | ProviderHost.ProviderHost;

export function makeAcpRegistryAdapterDriver<Config extends AcpRegistrySettings>(
  driverKind: ProviderDriverKind,
  configSchema: Schema.Codec<Config, unknown>,
  configureEnvironment: (config: Config, environment: NodeJS.ProcessEnv) => NodeJS.ProcessEnv = (
    _config,
    environment,
  ) => environment,
): ProviderAdapterDriver<Config, AcpRegistryAdapterV2DriverEnv> {
  return {
    driverKind,
    configSchema,
    defaultConfig: () => Schema.decodeSync(configSchema)({}),
    create: Effect.fn("AcpRegistryAdapterV2Driver.create")(
      function* (input: ProviderAdapterDriverCreateInput<Config>) {
        const hostEnvironment = yield* HostProcess.Environment;
        const selfInvocation = yield* resolveSelfInvocation();
        const providerEventLoggers = yield* ProviderEventLoggers.ProviderEventLoggers;
        const makeNativeLogger = yield* makeAcpNativeLoggerFactory();
        const settings = { ...input.config, enabled: input.enabled };
        const environment = configureEnvironment(
          input.config,
          yield* mergeProviderInstanceEnvironment(input.environment, hostEnvironment),
        );
        const continuationRequests =
          yield* ProviderContinuationRequests.ProviderContinuationRequests;
        const acp = yield* makeAcpRegistryAdapterV2({
          driverKind,
          instanceId: input.instanceId,
          settings,
          environment,
          selfInvocation,
          continuationRequests,
          nativeLogging: (threadId) =>
            makeNativeLogger({
              nativeEventLogger: providerEventLoggers.native,
              provider: driverKind,
              threadId,
            }),
        });
        if (driverKind !== "copilot" || copilotSdkTransportDisabled(environment)) return acp;
        const catalog = yield* AcpRegistrySupport.AcpRegistryCatalog;
        const coordinator = Option.getOrUndefined(
          yield* Effect.serviceOption(AcpRegistryRuntimeCoordinator.AcpRegistryRuntimeCoordinator),
        );
        const sdk = yield* makeCopilotSdkAdapterV2({
          instanceId: input.instanceId,
          continuationRequests,
          // The probe already lists Copilot's commands and skills; a session adds project-level
          // ones, so merge instead of replacing what the probe found.
          ...(coordinator === undefined
            ? {}
            : {
                publishCommands: Effect.fn("CopilotSdk.publishCommands")(function* (
                  commands: ReadonlyArray<CopilotSdkCommandInfo>,
                ) {
                  const existing = Option.getOrUndefined(
                    yield* coordinator.getAvailableCommands(input.instanceId),
                  );
                  const merged = new Map(
                    (existing?.slashCommands ?? []).map((command) => [
                      command.name.toLowerCase(),
                      command,
                    ]),
                  );
                  for (const command of normalizeAcpRegistryCommands(
                    commands.map((command) => ({
                      name: command.name,
                      description: command.description,
                      ...(command.hint
                        ? { input: { type: "text" as const, hint: command.hint } }
                        : {}),
                    })),
                  ).slashCommands)
                    merged.set(command.name.toLowerCase(), command);
                  yield* coordinator.publishAvailableCommands(input.instanceId, {
                    slashCommands: [...merged.values()],
                    skills: existing?.skills ?? [],
                  });
                }),
              }),
          resolveSpawn: (cwd) =>
            catalog.resolve(settings, cwd, environment).pipe(
              Effect.map((resolved) => ({
                command: resolved.spawn.command,
                args: resolved.spawn.args,
                env: { ...environment, ...resolved.spawn.env },
                cwd,
              })),
              Effect.mapError(
                (cause) =>
                  new CopilotSdkSpawnError({
                    detail: "Cannot resolve the Copilot executable",
                    cause,
                  }),
              ),
            ),
        });
        return withCopilotSdkTransport(sdk, acp);
      },
      (effect, input) =>
        effect.pipe(
          Effect.mapError(
            (cause) =>
              new ProviderAdapterDriverCreateError({
                driver: driverKind,
                instanceId: input.instanceId,
                detail: "Failed to create ACP Registry adapter.",
                cause,
              }),
          ),
        ),
    ),
  };
}

export const AcpRegistryAdapterV2Driver = makeAcpRegistryAdapterDriver(
  ACP_REGISTRY_PROVIDER,
  AcpRegistrySettings,
);
