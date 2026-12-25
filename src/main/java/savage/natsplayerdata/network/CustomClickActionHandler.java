package savage.natsplayerdata.network;

import com.mojang.authlib.GameProfile;
import net.minecraft.nbt.CompoundTag;
import net.minecraft.nbt.Tag;
import net.minecraft.resources.Identifier;
import net.minecraft.server.MinecraftServer;
import net.minecraft.server.level.ServerPlayer;
import savage.natsplayerdata.NATSPlayerDataBridge;

import java.util.HashMap;
import java.util.Map;
import java.util.Optional;
import java.util.function.BiConsumer;

/**
 * Handles incoming {@code ServerboundCustomClickActionPacket} packets for actions in this mod's
 * namespace. Ported unchanged from the {@code dialog-test} exploration mod.
 *
 * <p><b>Threading:</b> {@link savage.natsplayerdata.mixin.DialogClickMixin} intercepts
 * {@code handleCustomClickAction} at {@code HEAD}, before vanilla's same-thread check, so
 * {@link #handle} runs on the netty i/o thread. Every registered handler is dispatched via
 * {@link MinecraftServer#execute(Runnable)} so it actually runs on the main server thread -
 * touching the world or a dialog from the netty thread corrupts server state.</p>
 */
public class CustomClickActionHandler {
    private static final Map<Identifier, BiConsumer<ServerPlayer, CompoundTag>> HANDLERS = new HashMap<>();

    public static void register(Identifier id, BiConsumer<ServerPlayer, CompoundTag> handler) {
        HANDLERS.put(id, handler);
    }

    /**
     * @return {@code true} if this action belongs to a registered handler (in which case vanilla
     *         handling should be cancelled).
     */
    public static boolean handle(MinecraftServer server, GameProfile profile, Identifier id, Optional<Tag> payload) {
        BiConsumer<ServerPlayer, CompoundTag> consumer = HANDLERS.get(id);
        if (consumer == null) {
            return false;
        }

        CompoundTag tag = payload.filter(t -> t instanceof CompoundTag)
                .map(t -> (CompoundTag) t)
                .orElseGet(CompoundTag::new);

        server.execute(() -> {
            ServerPlayer player = server.getPlayerList().getPlayer(profile.id());
            if (player == null) {
                return;
            }
            try {
                consumer.accept(player, tag);
            } catch (Exception e) {
                NATSPlayerDataBridge.LOGGER.error("Dialog action '{}' from {} failed", id, player.getName().getString(), e);
            }
        });
        return true;
    }
}
