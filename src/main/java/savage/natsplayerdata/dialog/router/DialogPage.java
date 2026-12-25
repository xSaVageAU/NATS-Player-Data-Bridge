package savage.natsplayerdata.dialog.router;

import net.minecraft.server.dialog.Dialog;
import net.minecraft.server.level.ServerPlayer;

/**
 * One screen in the dialog navigation graph. Ported from the {@code dialog-test} exploration mod.
 *
 * <p>A page is a <em>pure renderer</em>: given the viewing player and the {@link DialogRouter}
 * (for stack-aware decisions, e.g. whether the footer button should read "Back" or "Close"),
 * it produces a fresh {@link Dialog}. Pages must be cheap and free of side effects - the router
 * re-renders the current page on every navigation event and on {@code refresh}, so rendering the
 * same page twice must be safe.</p>
 *
 * <p>Side-effecting operations (writing config, cleaning a session, restoring a backup) belong in
 * {@link DialogRouter#registerLeaf leaf actions}, not in {@link #render}.</p>
 */
public interface DialogPage {

    /**
     * Stable identifier for this page. Static pages are looked up by this key when a client asks to
     * navigate to them (the {@code page} field of a {@code push} nav action) and it is used for
     * de-duplication inside the navigation stack.
     */
    String key();

    /** Builds the dialog shown for this page. Called every time the page becomes the stack top. */
    Dialog render(ServerPlayer player, DialogRouter router);

    /**
     * Key of the page that should sit directly beneath this one when it is opened as an entry point
     * via {@link DialogRouter#open}. Returning {@code null} marks this page as a navigation root
     * (its footer button closes the dialog instead of going back).
     */
    default String parentKey() {
        return null;
    }
}
