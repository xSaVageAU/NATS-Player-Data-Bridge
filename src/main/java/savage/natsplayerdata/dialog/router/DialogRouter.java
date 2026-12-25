package savage.natsplayerdata.dialog.router;

import net.minecraft.core.Holder;
import net.minecraft.nbt.CompoundTag;
import net.minecraft.nbt.Tag;
import net.minecraft.network.chat.ClickEvent;
import net.minecraft.network.chat.Component;
import net.minecraft.network.protocol.common.ClientboundClearDialogPacket;
import net.minecraft.resources.Identifier;
import net.minecraft.server.dialog.ActionButton;
import net.minecraft.server.dialog.Dialog;
import net.minecraft.server.dialog.action.Action;
import net.minecraft.server.dialog.action.StaticAction;
import net.minecraft.server.level.ServerPlayer;
import savage.natsplayerdata.NATSPlayerDataBridge;
import savage.natsplayerdata.dialog.builder.DialogBuilder;

import java.util.HashMap;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Server-authoritative navigation for dynamic dialogs. Ported from the {@code dialog-test}
 * exploration mod's {@code DialogRouter} (the full static-registry version, not the per-NPC-closure
 * fork used by {@code quest-npcs}) - this mod's admin menu is a single global tree, the same shape
 * {@code dialog-test} was built for.
 *
 * <p>Each admin owns a {@link NavStack} of {@link DialogPage}s. Opening a screen pushes a page; the
 * footer "Back" button pops one and re-renders whatever is underneath; "Close" clears the stack and
 * dismisses the dialog. Because the whole stack lives on the server and every button round-trips
 * through {@link #handleNav}, "open menu -&gt; open sessions -&gt; back" always returns to the exact
 * menu the admin came from.</p>
 *
 * <h2>Threading</h2>
 * Every public mutator must run on the server thread. Navigation actions arrive on the netty thread
 * inside {@code ServerboundCustomClickActionPacket}; {@code CustomClickActionHandler} hops them onto
 * the main thread via {@code server.execute(...)} before calling {@link #handleNav}.
 *
 * <h2>Client contract</h2>
 * Router dialogs are built with {@link net.minecraft.server.dialog.DialogAction#NONE} (see
 * {@link savage.natsplayerdata.dialog.DialogPages#ROUTER_AFTER_ACTION}): the current dialog screen
 * stays up while the nav packet round-trips, and the server responds with either the next
 * {@code openDialog} (navigation - swaps the screen with no flash) or a
 * {@link ClientboundClearDialogPacket} (close). All buttons use custom
 * {@code nats-player-data-bridge:nav} click events rather than {@code run_command} so they are never
 * gated by the client's command-confirmation prompt.
 */
public final class DialogRouter {

    /** Identifier of the custom click action every router button sends. */
    public static final Identifier NAV_ACTION = NATSPlayerDataBridge.id("nav");

    /** Hard cap on stack depth / parent-chain walking, guarding against misconfigured cycles. */
    static final int MAX_DEPTH = 24;

    private final Map<UUID, NavStack> stacks = new ConcurrentHashMap<>();
    private final Map<String, DialogPage> registry = new HashMap<>();
    private final Map<String, LeafAction> leafActions = new HashMap<>();

    /**
     * A registered side effect - the target of a {@code leaf} nav action. Receives the full payload
     * attached via {@link #leaf(String, CompoundTag)} (plus {@code op}/{@code id}), so one leaf id can
     * act on whichever dynamic target (session uuid, backup revision, ...) the button was built with -
     * static pages can't carry that, since they're only reachable by a fixed key.
     */
    @FunctionalInterface
    public interface LeafAction {
        void run(ServerPlayer player, DialogRouter router, CompoundTag payload);
    }

    // ------------------------------------------------------------------
    // Registration
    // ------------------------------------------------------------------

    /** Registers a statically reachable page (one a client button can name via a {@code page} action). */
    public DialogRouter register(DialogPage page) {
        registry.put(page.key(), page);
        return this;
    }

    /**
     * Registers a named side effect - the target of a {@code leaf} nav action. Leaf actions run on the
     * server thread and typically finish by calling {@link #back} / {@link #close} / {@link #refresh}.
     */
    public DialogRouter registerLeaf(String id, LeafAction action) {
        leafActions.put(id, action);
        return this;
    }

    /** @return the registered page for {@code key}, or {@code null}. */
    public DialogPage page(String key) {
        return registry.get(key);
    }

    // ------------------------------------------------------------------
    // Entry points
    // ------------------------------------------------------------------

    /**
     * Opens {@code page} as a fresh navigation root, discarding any existing stack for the player.
     * Use this for genuinely top-level screens (the main admin menu).
     */
    public void openRoot(ServerPlayer player, DialogPage page) {
        stack(player).root(page);
        render(player);
    }

    /**
     * Opens {@code page} with its full parent chain rebuilt underneath it (from {@link DialogPage#parentKey()}),
     * discarding any existing stack. Use this for entry points that are logically nested.
     */
    public void open(ServerPlayer player, DialogPage page) {
        stack(player).seed(page, registry, MAX_DEPTH);
        render(player);
    }

    // ------------------------------------------------------------------
    // In-flow navigation
    // ------------------------------------------------------------------

    /** Navigates to {@code page} (unwinds to it if already present, otherwise pushes). */
    public void push(ServerPlayer player, DialogPage page) {
        stack(player).push(page, MAX_DEPTH);
        render(player);
    }

    /** Replaces the current top of stack with {@code page} (same depth, different screen). */
    public void replaceTop(ServerPlayer player, DialogPage page) {
        stack(player).replaceTop(page);
        render(player);
    }

    /**
     * Pops one level. A {@code back} that would empty the stack is a no-op redraw instead of a
     * close: only the explicit "Close" button (or a leaf action) closes the dialog.
     */
    public void back(ServerPlayer player) {
        NavStack stack = stack(player);
        if (stack.size() > 1) {
            stack.pop();
        }
        render(player);
    }

    /** Unwinds to the bottom-most page. */
    public void home(ServerPlayer player) {
        if (stack(player).home()) {
            render(player);
        } else {
            close(player);
        }
    }

    /** Re-renders the current top of stack (used by "Refresh" buttons and stale-click recovery). */
    public void refresh(ServerPlayer player) {
        render(player);
    }

    /**
     * Clears the player's stack and dismisses the dialog. A single clear is enough because
     * {@link #render} keeps the client's screen chain flat (see the note there).
     */
    public void close(ServerPlayer player) {
        stacks.remove(player.getUUID());
        player.connection.send(ClientboundClearDialogPacket.INSTANCE);
    }

    /** Drops the player's stack without touching their client (for disconnect cleanup). */
    public void forget(ServerPlayer player) {
        stacks.remove(player.getUUID());
    }

    // ------------------------------------------------------------------
    // Queries
    // ------------------------------------------------------------------

    public boolean canGoBack(ServerPlayer player) {
        NavStack stack = stacks.get(player.getUUID());
        return stack != null && stack.size() > 1;
    }

    public int depth(ServerPlayer player) {
        NavStack stack = stacks.get(player.getUUID());
        return stack == null ? 0 : stack.size();
    }

    // ------------------------------------------------------------------
    // Nav packet dispatch
    // ------------------------------------------------------------------

    /**
     * Handles one {@code nats-player-data-bridge:nav} custom action. Must run on the server thread.
     * Recognised payloads: {@code {op:"back"|"home"|"close"|"refresh"}}, {@code {op:"page", page:"<key>"}},
     * {@code {op:"leaf", id:"<id>"}}. Anything unrecognised falls back to a redraw.
     *
     * <p>A nav with no live stack (a stale click from a dialog that was already dismissed - possible
     * because {@code DialogAction.NONE} leaves the old screen briefly interactive) is answered with a
     * bare clear so it can never resurrect a closed dialog.</p>
     */
    public void handleNav(ServerPlayer player, CompoundTag payload) {
        String op = payload.getStringOr("op", "");
        if (op.equals("close")) {
            close(player);
            return;
        }
        if (stacks.get(player.getUUID()) == null) {
            player.connection.send(ClientboundClearDialogPacket.INSTANCE);
            return;
        }
        switch (op) {
            case "back" -> back(player);
            case "home" -> home(player);
            case "refresh" -> refresh(player);
            case "page" -> {
                DialogPage target = registry.get(payload.getStringOr("page", ""));
                if (target != null) {
                    push(player, target);
                } else {
                    NATSPlayerDataBridge.LOGGER.warn("nav: unknown page '{}' from {}", payload.getStringOr("page", ""), player.getName().getString());
                    recover(player);
                }
            }
            case "leaf" -> {
                LeafAction leaf = leafActions.get(payload.getStringOr("id", ""));
                if (leaf != null) {
                    leaf.run(player, this, payload);
                } else {
                    NATSPlayerDataBridge.LOGGER.warn("nav: unknown leaf '{}' from {}", payload.getStringOr("id", ""), player.getName().getString());
                    recover(player);
                }
            }
            default -> recover(player);
        }
    }

    private void recover(ServerPlayer player) {
        if (depth(player) > 0) {
            render(player);
        } else {
            close(player);
        }
    }

    // ------------------------------------------------------------------
    // Button / action helpers
    // ------------------------------------------------------------------

    /** A bare nav action: {@code {op:"back"}}, {@code {op:"close"}}, {@code {op:"refresh"}}, ... */
    public static Action op(String op) {
        CompoundTag tag = new CompoundTag();
        tag.putString("op", op);
        return custom(tag);
    }

    /** A "navigate to registered page" action. */
    public static Action toPage(String pageKey) {
        CompoundTag tag = new CompoundTag();
        tag.putString("op", "page");
        tag.putString("page", pageKey);
        return custom(tag);
    }

    /** A "run this named side effect" action, carrying no extra data. */
    public static Action leaf(String leafId) {
        return leaf(leafId, new CompoundTag());
    }

    /** As above, but merges {@code extra} into the payload the {@link LeafAction} receives. */
    public static Action leaf(String leafId, CompoundTag extra) {
        CompoundTag tag = extra.copy();
        tag.putString("op", "leaf");
        tag.putString("id", leafId);
        return custom(tag);
    }

    private static Action custom(CompoundTag tag) {
        return new StaticAction(new ClickEvent.Custom(NAV_ACTION, Optional.<Tag>of(tag)));
    }

    /** Standard footer button: "Close" for the root/close case. */
    public ActionButton footerButton(ServerPlayer player) {
        return footerButton(player, "Close");
    }

    /** As {@link #footerButton(ServerPlayer)} but with a custom label for the root/close case. */
    public ActionButton footerButton(ServerPlayer player, String closeLabel) {
        return canGoBack(player)
                ? DialogBuilder.button(Component.literal("« Back"), op("back"))
                : DialogBuilder.button(Component.literal(closeLabel), op("close"));
    }

    // ------------------------------------------------------------------
    // Internals
    // ------------------------------------------------------------------

    private NavStack stack(ServerPlayer player) {
        return stacks.computeIfAbsent(player.getUUID(), k -> new NavStack());
    }

    private void render(ServerPlayer player) {
        NavStack stack = stacks.get(player.getUUID());
        if (stack == null || stack.isEmpty()) {
            close(player);
            return;
        }
        Dialog dialog = stack.peek().render(player, this);
        // Clear before showing: the client threads every dialog's "previous screen" to the one it
        // replaced, so without this the chain grows by one on every navigation (including "Back") and
        // a later close/ESC would only unwind a single step. Clearing first re-points the incoming
        // dialog's previous screen at the pre-dialog base, keeping the client stack flat. Both packets
        // are drained in the same client tick, so no intermediate frame is drawn.
        player.connection.send(ClientboundClearDialogPacket.INSTANCE);
        player.openDialog(Holder.direct(dialog));
    }
}
