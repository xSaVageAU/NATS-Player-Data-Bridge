package savage.natsplayerdata.dialog;

import net.minecraft.nbt.CompoundTag;
import net.minecraft.network.chat.Component;
import net.minecraft.server.dialog.ActionButton;
import net.minecraft.server.dialog.Dialog;
import net.minecraft.server.dialog.DialogAction;
import net.minecraft.server.dialog.body.DialogBody;
import net.minecraft.server.level.ServerPlayer;
import savage.natsplayerdata.commands.subs.AdminSubCommand;
import savage.natsplayerdata.commands.subs.SessionSubCommand;
import savage.natsplayerdata.dialog.builder.DialogBuilder;
import savage.natsplayerdata.dialog.router.DialogPage;
import savage.natsplayerdata.dialog.router.DialogRouter;
import savage.natsplayerdata.model.PlayerState;
import savage.natsplayerdata.storage.SessionStorage;

import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import java.util.function.BiFunction;

/**
 * Every screen the {@link DialogRouter} can show, plus the renderers that build them. Add a page
 * here (and a button linking to it) as each new screen (Sessions, Backups, Settings, ...) gets
 * built out.
 */
public final class DialogPages {

    // Page keys - referenced by nav actions and parent links. Keep in sync with the constants below.
    public static final String KEY_MAIN_MENU = "main_menu";
    public static final String KEY_STATUS = "status";
    public static final String KEY_SESSIONS = "sessions";

    // Leaf action ids.
    private static final String LEAF_SESSIONS_OPEN_CONFIRM = "sessions.open_confirm";
    private static final String LEAF_SESSIONS_EXECUTE_CLEAN = "sessions.execute_clean";

    /**
     * After-action for every router dialog. NONE keeps the current dialog screen on-screen while
     * the nav packet round-trips, so the server's replacement openDialog swaps it in with no flash.
     * It also leaves the client on a real DialogScreen, which is what lets the server dismiss it
     * later with a ClientboundClearDialogPacket (WAIT_FOR_RESPONSE would strand the player on the
     * un-clearable "waiting" screen; CLOSE would flash the screen underneath on every click).
     */
    public static final DialogAction ROUTER_AFTER_ACTION = DialogAction.NONE;

    public static final DialogPage MAIN_MENU = new SimplePage(KEY_MAIN_MENU, null, DialogPages::mainMenu);
    public static final DialogPage STATUS = new SimplePage(KEY_STATUS, KEY_MAIN_MENU, DialogPages::status);
    public static final DialogPage SESSIONS = new SimplePage(KEY_SESSIONS, KEY_MAIN_MENU, DialogPages::sessions);

    private DialogPages() {}

    /** Registers every static page + leaf action on {@code router}. */
    public static void installOn(DialogRouter router) {
        router.register(MAIN_MENU)
                .register(STATUS)
                .register(SESSIONS);

        // Session button clicked -> push a confirm screen built for that specific uuid/name/server.
        router.registerLeaf(LEAF_SESSIONS_OPEN_CONFIRM, (player, r, payload) -> {
            UUID uuid = UUID.fromString(payload.getStringOr("uuid", ""));
            String name = payload.getStringOr("name", uuid.toString());
            String server = payload.getStringOr("server", "unknown");
            r.push(player, confirmClean(uuid, name, server));
        });

        // Confirmed -> reuse SessionSubCommand's existing async cross-server RPC-check logic via a
        // synthesized CommandSourceStack, rather than duplicating it here.
        router.registerLeaf(LEAF_SESSIONS_EXECUTE_CLEAN, (player, r, payload) -> {
            String uuid = payload.getStringOr("uuid", "");
            SessionSubCommand.cleanSession(player.createCommandSourceStack(), uuid);
            r.back(player);
        });
    }

    // ------------------------------------------------------------------
    // Static page renderers
    // ------------------------------------------------------------------

    private static Dialog mainMenu(ServerPlayer player, DialogRouter router) {
        return DialogBuilder.multiAction(
                Component.literal("NATS Bridge - Admin Menu"),
                List.of(),
                List.of(
                        DialogBuilder.button(Component.literal("Status"), DialogRouter.toPage(KEY_STATUS)),
                        DialogBuilder.button(Component.literal("Sessions"), DialogRouter.toPage(KEY_SESSIONS))
                ),
                Optional.of(router.footerButton(player)),
                1,
                ROUTER_AFTER_ACTION
        );
    }

    private static Dialog status(ServerPlayer player, DialogRouter router) {
        return DialogBuilder.notice(
                Component.literal("NATS Bridge - Status"),
                List.<DialogBody>of(DialogBuilder.plainMessage(Component.literal(AdminSubCommand.buildStatusText()))),
                router.footerButton(player),
                ROUTER_AFTER_ACTION
        );
    }

    private static Dialog sessions(ServerPlayer player, DialogRouter router) {
        var allSessions = SessionStorage.getInstance().getAllSessions();
        var dirtySessions = allSessions.stream()
                .filter(e -> e.state().state() == PlayerState.DIRTY)
                .toList();

        if (dirtySessions.isEmpty()) {
            return DialogBuilder.notice(
                    Component.literal("NATS Bridge - Sessions"),
                    List.<DialogBody>of(DialogBuilder.plainMessage(Component.literal(
                            "No DIRTY sessions found. Cluster is healthy! (Total tracked: " + allSessions.size() + ")"))),
                    router.footerButton(player),
                    ROUTER_AFTER_ACTION
            );
        }

        List<ActionButton> buttons = new ArrayList<>();
        for (var entry : dirtySessions) {
            var s = entry.state();
            String uuidStr = s.uuid().toString();
            String displayName = (s.lastKnownName() != null) ? s.lastKnownName() : uuidStr.substring(0, 8) + "...";
            String server = s.lastServer();

            CompoundTag tag = new CompoundTag();
            tag.putString("uuid", uuidStr);
            tag.putString("name", displayName);
            tag.putString("server", server);

            buttons.add(DialogBuilder.button(
                    Component.literal(displayName),
                    220,
                    DialogRouter.leaf(LEAF_SESSIONS_OPEN_CONFIRM, tag),
                    Component.literal("on " + server + " (Rev: " + entry.revision() + ")")
            ));
        }

        return DialogBuilder.multiAction(
                Component.literal("NATS Bridge - Sessions (" + dirtySessions.size() + ")"),
                List.of(),
                buttons,
                Optional.of(router.footerButton(player)),
                1,
                ROUTER_AFTER_ACTION
        );
    }

    /** Ad hoc, per-session confirm screen - not in the static registry, only reachable via a leaf push. */
    private static DialogPage confirmClean(UUID uuid, String name, String server) {
        return new SimplePage("sessions_confirm_" + uuid, KEY_SESSIONS, (player, router) -> {
            CompoundTag tag = new CompoundTag();
            tag.putString("uuid", uuid.toString());

            ActionButton yes = DialogBuilder.button(Component.literal("Yes, Clean"), DialogRouter.leaf(LEAF_SESSIONS_EXECUTE_CLEAN, tag));
            ActionButton no = DialogBuilder.button(Component.literal("Cancel"), DialogRouter.op("back"));

            return DialogBuilder.confirmation(
                    Component.literal("NATS Bridge - Confirm Clean"),
                    List.<DialogBody>of(DialogBuilder.plainMessage(Component.literal(
                            "Force-clean session for " + name + ", locked on " + server + "?"))),
                    yes,
                    no,
                    ROUTER_AFTER_ACTION
            );
        });
    }

    // ------------------------------------------------------------------
    // Page adapter
    // ------------------------------------------------------------------

    private record SimplePage(String key, String parentKey, BiFunction<ServerPlayer, DialogRouter, Dialog> renderer) implements DialogPage {
        @Override
        public Dialog render(ServerPlayer player, DialogRouter router) {
            return renderer.apply(player, router);
        }
    }
}
