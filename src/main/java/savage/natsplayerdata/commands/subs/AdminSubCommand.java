package savage.natsplayerdata.commands.subs;

import com.mojang.brigadier.builder.LiteralArgumentBuilder;
import com.mojang.brigadier.exceptions.CommandSyntaxException;
import net.minecraft.commands.CommandSourceStack;
import net.minecraft.commands.Commands;
import net.minecraft.network.chat.Component;
import savage.natsfabric.NatsManager;
import savage.natsplayerdata.NATSPlayerDataBridge;
import savage.natsplayerdata.dialog.DialogPages;
import savage.natsplayerdata.storage.PersistenceService;

import java.util.UUID;
import java.util.stream.Stream;

/**
 * Handles administrative status and diagnostic commands.
 */
public class AdminSubCommand {

    public static LiteralArgumentBuilder<CommandSourceStack> registerInfo() {
        return Commands.literal("info")
            .executes(ctx -> showInfo(ctx.getSource()));
    }

    public static LiteralArgumentBuilder<CommandSourceStack> registerMenu() {
        return Commands.literal("menu")
            .executes(ctx -> showMenu(ctx.getSource()));
    }

    private static int showMenu(CommandSourceStack source) throws CommandSyntaxException {
        NATSPlayerDataBridge.ROUTER.openRoot(source.getPlayerOrException(), DialogPages.MAIN_MENU);
        return 1;
    }

    public static LiteralArgumentBuilder<CommandSourceStack> registerDebug() {
        return Commands.literal("debug")
            .then(Commands.literal("on").executes(ctx -> setDebug(ctx.getSource(), true)))
            .then(Commands.literal("off").executes(ctx -> setDebug(ctx.getSource(), false)))
            .executes(ctx -> toggleDebug(ctx.getSource()));
    }

    private static int toggleDebug(CommandSourceStack source) {
        var config = NATSPlayerDataBridge.getConfig();
        if (config == null) return 0;
        
        config.debug = !config.debug;
        config.save();
        
        source.sendSuccess(() -> Component.literal("§7NATS Bridge: Debug mode " + (config.debug ? "§aENABLED" : "§cDISABLED")), true);
        return 1;
    }

    private static int setDebug(CommandSourceStack source, boolean value) {
        var config = NATSPlayerDataBridge.getConfig();
        if (config == null) return 0;
        
        config.debug = value;
        config.save();
        
        source.sendSuccess(() -> Component.literal("§7NATS Bridge: Debug mode " + (config.debug ? "§aENABLED" : "§cDISABLED")), true);
        return 1;
    }

    private static int showInfo(CommandSourceStack source) {
        for (String line : buildStatusText().split("\n")) {
            source.sendSuccess(() -> Component.literal(line), false);
        }
        return 1;
    }

    /**
     * Builds the status report shown by both /nats info (one chat line per entry)
     * and the Status dialog (as one multi-line body). Kept as the single source
     * of truth so the two surfaces can't drift apart.
     */
    public static String buildStatusText() {
        var config = NATSPlayerDataBridge.getConfig();
        boolean connected = NatsManager.getInstance().isConnected();
        String serverName = NatsManager.getInstance().getServerName();

        StringBuilder sb = new StringBuilder();
        sb.append("§b--- NATS Player Data Bridge Status ---\n");
        sb.append("§7Status: ").append(connected ? "§aCONNECTED" : "§cDISCONNECTED").append("\n");
        sb.append("§7Server Node: §f").append(serverName);

        boolean hasVault = PersistenceService.hasPendingSyncs();
        if (hasVault) {
            long count;
            try (Stream<UUID> uuids = PersistenceService.getPendingUUIDs()) {
                count = uuids.count();
            }
            sb.append("\n§c[!] Local Vault: §e").append(count).append(" player(s) pending recovery");
        } else {
            sb.append("\n§7Local Vault: §aCLEAN");
        }

        if (config != null) {
            sb.append("\n§7Data Bucket: §e").append(config.dataBucketName);
            sb.append("\n§7Backup Bucket: §e").append(config.backupBucketName);
            sb.append("\n§7Sync Stats/Adv: §f").append(config.syncStats).append(" / ").append(config.syncAdvancements);
            sb.append("\n§7Filter Mode: §f").append(config.filterMode.toUpperCase());
            sb.append("\n§7Debug Mode: ").append(config.debug ? "§aENABLED" : "§7DISABLED");
        }

        return sb.toString();
    }
}
