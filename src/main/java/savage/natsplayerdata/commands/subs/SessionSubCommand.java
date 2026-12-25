package savage.natsplayerdata.commands.subs;

import com.mojang.brigadier.builder.LiteralArgumentBuilder;
import net.minecraft.commands.CommandSourceStack;
import net.minecraft.commands.Commands;
import net.minecraft.network.chat.Component;
import savage.natsfabric.NatsManager;
import savage.natsplayerdata.session.SessionManager;
import savage.natsplayerdata.model.PlayerState;
import savage.natsplayerdata.storage.SessionStorage;
import savage.natsplayerdata.storage.StorageLifecycleManager;

import java.time.Duration;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;

/**
 * Handles cluster-wide session and lock management.
 */
public class SessionSubCommand {

    public static LiteralArgumentBuilder<CommandSourceStack> register() {
        return Commands.literal("sessions")
            // list [page]
            .then(Commands.literal("list")
                .then(Commands.argument("page", com.mojang.brigadier.arguments.IntegerArgumentType.integer(1))
                    .executes(ctx -> listSessions(ctx.getSource(), com.mojang.brigadier.arguments.IntegerArgumentType.getInteger(ctx, "page"))))
                .executes(ctx -> listSessions(ctx.getSource(), 1)))
            
            // clean <target>
            .then(Commands.literal("clean")
                .then(Commands.argument("target", com.mojang.brigadier.arguments.StringArgumentType.string())
                    .executes(ctx -> {
                        String target = com.mojang.brigadier.arguments.StringArgumentType.getString(ctx, "target");
                        return cleanSession(ctx.getSource(), target);
                    })));
    }

    private static int listSessions(CommandSourceStack source, int page) {
        var allSessions = SessionStorage.getInstance().getAllSessions();
        
        // 1. Filter to only show DIRTY sessions
        var dirtySessions = allSessions.stream()
            .filter(e -> e.state().state() == PlayerState.DIRTY)
            .toList();

        if (dirtySessions.isEmpty()) {
            source.sendSuccess(() -> Component.literal("§aNo DIRTY sessions found. Cluster is healthy! §8(Total tracked: " + allSessions.size() + ")"), false);
            return 1;
        }

        int pageSize = 15;
        int total = dirtySessions.size();
        int totalPages = (int) Math.ceil((double) total / pageSize);
        
        int currentPage = Math.max(1, Math.min(page, totalPages));
        int start = (currentPage - 1) * pageSize;
        int end = Math.min(start + pageSize, total);

        source.sendSuccess(() -> Component.literal("§b--- Found " + total + " Locked Sessions §8(Total tracked: " + allSessions.size() + ") §b(Page " + currentPage + "/" + totalPages + ") ---"), false);
        
        for (int i = start; i < end; i++) {
            var entry = dirtySessions.get(i);
            var s = entry.state();
            String displayName = (s.lastKnownName() != null) ? s.lastKnownName() : s.uuid().toString().substring(0, 8) + "...";
            
            var text = Component.literal("§e" + displayName + " ")
                .append(Component.literal("§7on §f" + s.lastServer() + " §8(Rev: " + entry.revision() + ")"));
            
            source.sendSuccess(() -> text, false);
        }

        // Navigation Footer
        if (totalPages > 1) {
            var nav = Component.literal("\n§7Page: ");
            if (currentPage > 1) {
                nav.append(Component.literal("§e[< Prev] ").withStyle(st -> st.withClickEvent(new net.minecraft.network.chat.ClickEvent.RunCommand("/nats sessions list " + (currentPage - 1)))));
            }
            nav.append(Component.literal("§f" + currentPage + " / " + totalPages + " "));
            if (currentPage < totalPages) {
                nav.append(Component.literal("§e[Next >]").withStyle(st -> st.withClickEvent(new net.minecraft.network.chat.ClickEvent.RunCommand("/nats sessions list " + (currentPage + 1)))));
            }
            source.sendSuccess(() -> nav, false);
        }
        return 1;
    }

    /**
     * Resolves {@code target} (a UUID or player name) and force-cleans its cluster session, after an
     * async cross-server check that it isn't actively online elsewhere. Public so the Sessions dialog
     * can drive the same logic (via a synthesized CommandSourceStack) for a UUID it already knows,
     * rather than duplicating the RPC-check flow.
     */
    public static int cleanSession(CommandSourceStack source, String target) {
        var sessions = SessionStorage.getInstance().getAllSessions();
        UUID targetUuid = null;
        String targetName = target;

        // 1. Try to parse as UUID first
        try {
            targetUuid = UUID.fromString(target);
        } catch (Exception ignored) {
            // 2. Not a UUID, search by name in active sessions
            for (var entry : sessions) {
                if (target.equalsIgnoreCase(entry.state().lastKnownName())) {
                    targetUuid = entry.state().uuid();
                    targetName = entry.state().lastKnownName();
                    break;
                }
            }
        }

        if (targetUuid == null) {
            source.sendFailure(Component.literal("§cCould not find an active cluster session for: " + target));
            return 0;
        }

        // Safety: Never clear session for a player currently online on this server
        if (source.getServer().getPlayerList().getPlayer(targetUuid) != null) {
            source.sendFailure(Component.literal("§cCannot clean session: Player §e" + targetName + " §cis currently online on this server!"));
            return 0;
        }

        final UUID finalUuid = targetUuid;
        final String finalTargetName = targetName;

        var entryOpt = SessionStorage.getInstance().fetchSession(targetUuid);
        if (entryOpt.isPresent()) {
            var session = entryOpt.get().state();
            if (session.state() == PlayerState.DIRTY) {
                String lastServer = session.lastServer();
                source.sendSuccess(() -> Component.literal("§7Querying status of §e" + finalTargetName + " §7on §f" + lastServer + "§7..."), false);
                
                CompletableFuture.runAsync(() -> {
                    var conn = NatsManager.getInstance().getConnection();
                    if (conn == null) {
                        source.sendFailure(Component.literal("§cError: NATS connection not available."));
                        return;
                    }
                    
                    byte[] response = null;
                    try {
                        var reply = conn.request("session.query." + lastServer, finalUuid.toString().getBytes(), Duration.ofSeconds(1));
                        if (reply != null) {
                            response = reply.getData();
                        }
                    } catch (Exception ignored) {}

                    if (response != null && "ONLINE".equals(new String(response))) {
                        source.sendFailure(Component.literal("§cCannot clean session: Player is actively online on server §e" + lastServer + "§c. Ask them to disconnect first!"));
                    } else {
                        // Either replied OFFLINE or request timed out (server crashed)
                        if (response == null) {
                            source.sendSuccess(() -> Component.literal("§e[!] Server §f" + lastServer + " §edid not respond. Assuming ghost lock from server crash."), true);
                        }
                        SessionManager.setSessionState(finalUuid, finalTargetName, PlayerState.CLEAN);
                        source.sendSuccess(() -> Component.literal("§aSuccessfully marked session for §e" + finalTargetName + "§a as CLEAN."), true);
                    }
                }, StorageLifecycleManager.VIRTUAL_EXECUTOR);
                return 1;
            }
        }

        SessionManager.setSessionState(finalUuid, finalTargetName, PlayerState.CLEAN);
        source.sendSuccess(() -> Component.literal("§aSuccessfully marked session for §e" + finalTargetName + "§a as CLEAN."), true);
        return 1;
    }
}
