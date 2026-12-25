package savage.natsplayerdata.merge;

import net.minecraft.nbt.CompoundTag;
import net.minecraft.nbt.NbtIo;
import net.minecraft.server.MinecraftServer;
import net.minecraft.server.level.ServerPlayer;
import net.minecraft.world.level.storage.LevelResource;
import savage.natsplayerdata.NATSPlayerDataBridge;
import savage.natsplayerdata.config.BridgeConfig;
import savage.natsplayerdata.model.PlayerDataBundle;
import savage.natsplayerdata.storage.DataStorage;
import savage.natsplayerdata.storage.SessionStorage;
import savage.natsplayerdata.util.BundlePacker;
import savage.natsplayerdata.util.DataVersionUtil;
import savage.natsplayerdata.util.LocalDiskIO;
import savage.natsplayerdata.util.Serialization;
import savage.natsplayerdata.sync.SyncService;

import java.io.ByteArrayOutputStream;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;

/**
 * Handles the merging of NATS cluster data with local player files. 
 * Acts as the final engine for applying synced state to the Minecraft world.
 */
public class DataMergeService {

    /**
     * Starts an asynchronous fetch for player data from the cluster.
     * Packs local world files into a NATS-ready CBOR bundle.
     * 
     * @param markClean If true, marks the session as CLEAN in NATS.
     */
    public static java.util.concurrent.CompletableFuture<Void> prepareAndPush(ServerPlayer player, MinecraftServer server, boolean markClean) {
        UUID uuid = player.getUUID();
        String playerName = player.getName().getString();

        // 1. Capture LIVE NBT (MUST BE MAIN THREAD)
        net.minecraft.world.level.storage.TagValueOutput output = net.minecraft.world.level.storage.TagValueOutput
                .createWithContext(net.minecraft.util.ProblemReporter.DISCARDING, server.registryAccess());
        player.saveWithoutId(output);
        CompoundTag nbt = output.buildResult();

        // 2. Capture Stats/Advancement saving (Triggers Vanilla disk writes)
        server.getPlayerList().getPlayerStats(player).save();
        server.getPlayerList().getPlayerAdvancements(player).save();

        Map<String, Object> stats = BundlePacker.captureStats(uuid, server);
        Map<String, Object> adv = BundlePacker.captureAdv(uuid, server);
        PlayerDataBundle bundle = BundlePacker.captureBundle(uuid, playerName, nbt, stats, adv);

        // 3. NATS DIVERSION: If NATS is down, save to the local vault instead of trying to push
        if (!savage.natsplayerdata.storage.StorageLifecycleManager.getInstance().isReady()) {
            NATSPlayerDataBridge.LOGGER.warn("Cluster: NATS is offline. Diverting sync for {} to local vault.", playerName);
            savage.natsplayerdata.storage.PersistenceService.saveToVault(uuid, bundle);
            return java.util.concurrent.CompletableFuture.completedFuture(null);
        }

        // 4. Offload the heavy lifting to the Sync Service and return the future
        return SyncService.pushAsync(uuid, playerName, bundle, markClean);
    }

    /**
     * Creates a manual backup snapshot for a player and pushes it to the backup
     * bucket.
     */
    public static void backUp(ServerPlayer player, MinecraftServer server) {
        backUpWithReason(player, server, savage.natsplayerdata.model.BackupMetadata.REASON_MANUAL, null);
    }

    /**
     * Creates a backup with a specific reason and optional tag.
     */
    public static void backUpWithReason(ServerPlayer player, MinecraftServer server, String reason, String tag) {
        UUID uuid = player.getUUID();
        String playerName = player.getName().getString();

        // 1. Capture LIVE NBT (Main Thread)
        net.minecraft.world.level.storage.TagValueOutput output = net.minecraft.world.level.storage.TagValueOutput
                .createWithContext(net.minecraft.util.ProblemReporter.DISCARDING, server.registryAccess());
        player.saveWithoutId(output);
        CompoundTag nbt = output.buildResult();

        // 2. Capture Stats/Advancements (Main Thread - Sync Disk Read to avoid races)
        server.getPlayerList().getPlayerStats(player).save();
        server.getPlayerList().getPlayerAdvancements(player).save();

        Map<String, Object> stats = BundlePacker.captureStats(uuid, server);
        Map<String, Object> adv = BundlePacker.captureAdv(uuid, server);
        
        // 3. Capture metadata (Main Thread - for safe dimension/server access)
        var meta = BundlePacker.captureMetadata(player, reason, tag);

        // 4. Async Backup Push with metadata
        SyncService.pushBackupAsync(BundlePacker.captureBundle(uuid, playerName, nbt, stats, adv), meta);
    }

    /**
     * Fetches cluster data and writes it to local disk before Minecraft loads it.
     */
    public static java.util.Optional<CompoundTag> fetchAndApply(UUID uuid, MinecraftServer server) {
        // CIRCUIT BREAKER: If NATS is down, fail fast to prevent blocking the Server Thread
        if (!savage.natsplayerdata.storage.StorageLifecycleManager.getInstance().isReady()) {
            NATSPlayerDataBridge.LOGGER.warn("Cluster: Skipping cluster merge for {} - Bridge is not ready/connected.", uuid);
            return java.util.Optional.empty();
        }

        BridgeConfig config = NATSPlayerDataBridge.getConfig();

        // SESSION LOCK: STRICT PULL GUARD
        var entryOpt = SessionStorage.getInstance().fetchSession(uuid);
        String localServerId = savage.natsfabric.NatsManager.getInstance().getServerName();
        if (entryOpt.isPresent()) {
            var session = entryOpt.get().state();
            // Data should ALWAYS be marked DIRTY by the time we pull, because QUERY_START
            // explicitly sets it.
            // If it's not locked by US right now, something is deeply wrong.
            if (session.state() != savage.natsplayerdata.model.PlayerState.DIRTY
                    || !localServerId.equals(session.lastServer())) {
                SyncService.consumePendingFetch(uuid); // Clear the pending task to prevent memory leaks
                throw new RuntimeException("CATASTROPHIC DATA SAFETY FAULT: Attempted to pull data for " + uuid
                        + " without explicit local lock acquisition! Lock owned by: " + session.lastServer());
            }
        } else {
            // We should never reach here, QUERY_START guarantees a lock is set before the
            // pull starts.
            throw new RuntimeException(
                    "CATASTROPHIC DATA SAFETY FAULT: Attempted to pull data for " + uuid + " but NO lock exists!");
        }

        // Check for pending async fetch
        Optional<PlayerDataBundle> bundleOpt = SyncService.consumePendingFetch(uuid);
        if (bundleOpt.isPresent()) {
            NATSPlayerDataBridge.debugLog("Cluster: Successfully consumed async pre-fetch for {}", uuid);
        } else {
            NATSPlayerDataBridge.debugLog("Cluster: No async fetch found for {}, performing blocking fallback pull...", uuid);
            bundleOpt = DataStorage.getInstance().fetchBundle(uuid);
        }

        if (bundleOpt.isEmpty())
            return java.util.Optional.empty();

        PlayerDataBundle bundle = bundleOpt.get();
        try {
            NATSPlayerDataBridge.debugLog("Sync: Unpacking bundle for {} [NBT: {}b, Stats: {} keys, Adv: {} keys]",
                    uuid, bundle.nbt().length, bundle.stats().size(), bundle.advancements().size());

            // 1. Read synced delta NBT from bundle
            java.io.ByteArrayInputStream bis = new java.io.ByteArrayInputStream(bundle.nbt());
            CompoundTag natsTag = NbtIo.read(new java.io.DataInputStream(bis),
                    net.minecraft.nbt.NbtAccounter.unlimitedHeap());

            // 2. Load the current local base data from disk
            CompoundTag finalTag = LocalDiskIO.readLocalNbt(uuid, server);

            // 2b. Upgrade both to the current version BEFORE merging. They can come from different
            // Minecraft versions, so one version number cannot describe the merged result.
            natsTag = DataVersionUtil.upgradeSynced(natsTag, server.getFixerUpper());
            finalTag = DataVersionUtil.upgradeLocal(finalTag, server.getFixerUpper());

            // 3. Merge: Synced NATS keys overwrite local data
            for (String key : natsTag.keySet()) {
                finalTag.put(key, natsTag.get(key));
            }

            // 3b. Handle keys that were omitted from the NATS bundle (e.g., emptied slots).
            // Without this, the merge silently falls back to the stale local disk data for
            // missing keys, causing duplication of dropped or cleared items.
            if (config != null) {
                switch (config.filterMode.toLowerCase()) {
                    case "whitelist" -> {
                        for (String key : config.filterKeys) {
                            if (!natsTag.contains(key)) {
                                finalTag.remove(key);
                            }
                        }
                    }
                    case "blacklist" -> {
                        // Iterate over a safe copy of the keys to avoid ConcurrentModificationException
                        java.util.Set<String> localKeys = new java.util.HashSet<>(finalTag.keySet());
                        for (String localKey : localKeys) {
                            // If it's not coming from NATS, and we didn't explicitly blacklist it,
                            // must have been deleted by the source server.
                            if (!natsTag.contains(localKey) && !config.filterKeys.contains(localKey)) {
                                finalTag.remove(localKey);
                            }
                        }
                    }
                    default -> {
                    }
                }
            }

            // 4. Write combined GZIPPED NBT back to disk (Vanilla compatibility)
            ByteArrayOutputStream bos = new ByteArrayOutputStream();
            NbtIo.writeCompressed(finalTag, bos);
            LocalDiskIO.writeBinary(server.getWorldPath(LevelResource.PLAYER_DATA_DIR).resolve(uuid + ".dat"),
                    bos.toByteArray());

            // 5. Write Stats and Advancements only if enabled AND data was actually synced
            if ((config == null || config.syncStats) && !bundle.stats().isEmpty()) {
                LocalDiskIO.writeText(server.getWorldPath(LevelResource.PLAYER_STATS_DIR).resolve(uuid + ".json"),
                        Serialization.JSON.writeValueAsString(bundle.stats()));
            }

            if ((config == null || config.syncAdvancements) && !bundle.advancements().isEmpty()) {
                LocalDiskIO.writeText(
                        server.getWorldPath(LevelResource.PLAYER_ADVANCEMENTS_DIR).resolve(uuid + ".json"),
                        Serialization.JSON.writeValueAsString(bundle.advancements()));
            }

            NATSPlayerDataBridge.debugLog("Cluster: Applied NATS bundle merge for {}", uuid);

            return java.util.Optional.of(finalTag);
        } catch (DataVersionUtil.NewerDataException e) {
            // Rethrow so Minecraft refuses the login. Returning empty would load the old local file instead,
            // which could duplicate or lose items.
            NATSPlayerDataBridge.LOGGER.error("Cluster: Refusing login for {} - {}. Update this server first.", uuid,
                    e.getMessage());
            throw e;
        } catch (Exception e) {
            NATSPlayerDataBridge.LOGGER.error("Sync Error: Failed to unpack bundle for {}: {}", uuid, e.getMessage());
            return java.util.Optional.empty();
        }
    }
}
