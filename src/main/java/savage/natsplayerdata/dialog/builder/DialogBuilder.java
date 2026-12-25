package savage.natsplayerdata.dialog.builder;

import net.minecraft.core.Holder;
import net.minecraft.network.chat.ClickEvent;
import net.minecraft.network.chat.Component;
import net.minecraft.server.dialog.ActionButton;
import net.minecraft.server.dialog.CommonButtonData;
import net.minecraft.server.dialog.CommonDialogData;
import net.minecraft.server.dialog.ConfirmationDialog;
import net.minecraft.server.dialog.Dialog;
import net.minecraft.server.dialog.DialogAction;
import net.minecraft.server.dialog.MultiActionDialog;
import net.minecraft.server.dialog.NoticeDialog;
import net.minecraft.server.dialog.action.Action;
import net.minecraft.server.dialog.action.StaticAction;
import net.minecraft.server.dialog.body.DialogBody;
import net.minecraft.server.dialog.body.PlainMessage;
import net.minecraft.server.level.ServerPlayer;

import java.util.List;
import java.util.Optional;

/**
 * Small fluent helper for building {@link Dialog}s in Java. Trimmed port of the {@code dialog-test}
 * exploration mod's {@code DialogBuilder} - kept to just what the admin menu currently needs (no
 * item-body or input-control helpers yet; add them the same way when a screen needs them).
 */
public final class DialogBuilder {

    private DialogBuilder() {}

    public static void open(ServerPlayer player, Dialog dialog) {
        player.openDialog(Holder.direct(dialog));
    }

    // --- Action & Button Helpers ---

    public static Action showDialog(Holder<Dialog> target) {
        return new StaticAction(new ClickEvent.ShowDialog(target));
    }

    public static ActionButton button(Component label, Action action) {
        return new ActionButton(new CommonButtonData(label, 150), Optional.of(action));
    }

    public static ActionButton button(Component label, int width, Action action) {
        return new ActionButton(new CommonButtonData(label, width), Optional.of(action));
    }

    public static ActionButton button(Component label, int width, Action action, Component tooltip) {
        return new ActionButton(new CommonButtonData(label, Optional.of(tooltip), width), Optional.of(action));
    }

    public static ActionButton closeButton(Component label) {
        return new ActionButton(new CommonButtonData(label, 150), Optional.empty());
    }

    // --- Body Element Helpers ---

    public static PlainMessage plainMessage(Component text) {
        return new PlainMessage(text, 260);
    }

    public static PlainMessage plainMessage(Component text, int width) {
        return new PlainMessage(text, width);
    }

    // --- Dialog Factory Methods ---

    /**
     * Shared {@link CommonDialogData} builder. {@code afterAction} controls what the client does
     * with the current dialog screen after a button is clicked - see
     * {@link savage.natsplayerdata.dialog.DialogPages#ROUTER_AFTER_ACTION} for why every router
     * page uses {@link DialogAction#NONE}.
     */
    public static CommonDialogData commonData(Component title, List<DialogBody> bodies, DialogAction afterAction) {
        return new CommonDialogData(title, Optional.empty(), true, false, afterAction, bodies, List.of());
    }

    public static NoticeDialog notice(Component title, List<DialogBody> bodies, ActionButton action, DialogAction afterAction) {
        return new NoticeDialog(commonData(title, bodies, afterAction), action);
    }

    public static ConfirmationDialog confirmation(Component title, List<DialogBody> bodies, ActionButton yes, ActionButton no, DialogAction afterAction) {
        return new ConfirmationDialog(commonData(title, bodies, afterAction), yes, no);
    }

    public static MultiActionDialog multiAction(Component title, List<DialogBody> bodies, List<ActionButton> actions, Optional<ActionButton> exitAction, int columns, DialogAction afterAction) {
        return new MultiActionDialog(commonData(title, bodies, afterAction), actions, exitAction, columns);
    }
}
