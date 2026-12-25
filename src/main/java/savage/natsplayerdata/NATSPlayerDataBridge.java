package savage.natsplayerdata;

import net.fabricmc.api.ModInitializer;
import net.minecraft.resources.Identifier;
import net.minecraft.server.MinecraftServer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import savage.natsplayerdata.commands.BridgeCommands;
import savage.natsplayerdata.config.BridgeConfig;
import savage.natsplayerdata.dialog.DialogPages;
import savage.natsplayerdata.dialog.router.DialogRouter;
import savage.natsplayerdata.events.HandshakeEvents;
import savage.natsplayerdata.events.LifecycleEvents;
import savage.natsplayerdata.events.PlayEvents;
import savage.natsplayerdata.network.CustomClickActionHandler;

/**
 * Main entry point for the NATS Player Data Bridge.
 * Synchronizes binary player state (NBT, Stats, Advancements) via CBOR across clusters.
 */
public class NATSPlayerDataBridge implements ModInitializer {
	public static final String MOD_ID = "nats-player-data-bridge";
	public static final Logger LOGGER = LoggerFactory.getLogger(MOD_ID);
	private static BridgeConfig config;

	/** Owns the per-admin navigation stack for the dialog-based admin menu. */
	public static final DialogRouter ROUTER = new DialogRouter();

	public static Identifier id(String path) {
		return Identifier.fromNamespaceAndPath(MOD_ID, path);
	}

	private static MinecraftServer SERVER;
	private static boolean stopping = false;

	public static MinecraftServer getServer() {
		return SERVER;
	}

	public static void setServer(MinecraftServer server) {
		SERVER = server;
	}

	public static boolean isStopping() {
		return stopping;
	}

	public static void setStopping(boolean value) {
		stopping = value;
	}

	public static BridgeConfig getConfig() {
		return config;
	}

	public static void debugLog(String message, Object... args) {
		if (config != null && config.debug) {
			LOGGER.info("[DEBUG] " + message, args);
		}
	}

	@Override
	public void onInitialize() {
		LOGGER.info("NATS Player Data Bridge initializing...");
		
		// Load config
		config = BridgeConfig.load();

		// Initialize Backup System
		savage.natsplayerdata.backup.BackupManager.getInstance();
		savage.natsplayerdata.backup.backupevents.AutoBackupManager.getInstance().init(config);

		// Register all backend services and events
		LifecycleEvents.register();
		PlayEvents.register();
		HandshakeEvents.register();
		BridgeCommands.register();

		// Dialog-based admin menu: register pages, then route nav clicks through the router.
		DialogPages.installOn(ROUTER);
		CustomClickActionHandler.register(DialogRouter.NAV_ACTION, ROUTER::handleNav);

		// Bootstrap the shared NATS connection manager (formerly the separate NATS-Fabric mod)
		savage.natsfabric.NatsManager.LOGGER.info("[NATS-Lib] Initializing Core NATS Library");
		savage.natsfabric.NatsManager nats = savage.natsfabric.NatsManager.getInstance();

		// Register with NATS shutdown coordination.
		// Tells the manager to wait for this mod to finish pushing data before closing.
		// 30s minimum: allows time to drain all online players' data on shutdown.
		nats.registerClient(MOD_ID, 30);

		// Register NATS connection recovery hook
		savage.natsfabric.event.NatsConnectionEvents.RECONNECTED.register((conn) -> {
			LOGGER.info("Cluster: NATS connection RESTORED. Re-arming RPC and reconciling local vault...");
			
			// 1. Re-arm RPC (Subscriptions likely died during disconnect)
			if (SERVER != null) {
				SERVER.execute(() -> savage.natsplayerdata.session.SessionManager.initRpcListener(SERVER));
			}

			// 2. Perform unified healing (Vault + Ghost Locks)
			savage.natsplayerdata.storage.StorageLifecycleManager.getInstance().reconcileLocalVault();
		});

		savage.natsfabric.NatsManager.LOGGER.info("[NATS-Lib] Core Library Ready");
		LOGGER.info("NATS Player Data Bridge: Binary CBOR engine ready.");
	}
}
