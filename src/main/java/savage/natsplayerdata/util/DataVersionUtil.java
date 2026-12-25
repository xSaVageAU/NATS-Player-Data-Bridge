package savage.natsplayerdata.util;

import com.mojang.datafixers.DataFixer;
import net.minecraft.SharedConstants;
import net.minecraft.nbt.CompoundTag;
import net.minecraft.nbt.NbtUtils;
import net.minecraft.util.datafix.DataFixTypes;

/**
 * Upgrades player NBT to this server's Minecraft data version.
 * Cluster data and local files can come from different versions, so each must be upgraded
 * from its own version before they are merged.
 */
public class DataVersionUtil {

    public static final String KEY = "DataVersion";

    /**
     * Assumed for data stored without a version, which is everything uploaded up to beta 10.
     * This is Minecraft 26.1.1, the oldest version the mod has supported.
     */
    private static final int OLDEST_SUPPORTED_VERSION = 4788;

    /** Thrown when cluster data was saved by a newer Minecraft version than this server runs. */
    public static class NewerDataException extends RuntimeException {
        public NewerDataException(int dataVersion, int serverVersion) {
            super("Player data was saved by a newer Minecraft version (data version " + dataVersion
                    + ", this server is " + serverVersion + ")");
        }
    }

    /**
     * Upgrades data that came from the cluster. Refuses data newer than this server.
     */
    public static CompoundTag upgradeSynced(CompoundTag tag, DataFixer fixer) {
        int version = NbtUtils.getDataVersion(tag, OLDEST_SUPPORTED_VERSION);
        if (version > currentVersion()) {
            throw new NewerDataException(version, currentVersion());
        }
        return upgrade(tag, fixer, version);
    }

    /**
     * Upgrades data read from the local player file. An empty tag means there is no local file.
     */
    public static CompoundTag upgradeLocal(CompoundTag tag, DataFixer fixer) {
        if (tag.isEmpty()) return tag;
        return upgrade(tag, fixer, NbtUtils.getDataVersion(tag, OLDEST_SUPPORTED_VERSION));
    }

    private static CompoundTag upgrade(CompoundTag tag, DataFixer fixer, int version) {
        CompoundTag upgraded = DataFixTypes.PLAYER.updateToCurrentVersion(fixer, tag, version);
        // The upgrade does not record the new version itself
        upgraded.putInt(KEY, currentVersion());
        return upgraded;
    }

    private static int currentVersion() {
        return SharedConstants.getCurrentVersion().dataVersion().version();
    }
}
