package savage.natsplayerdata.dialog.router;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.List;
import java.util.Map;

/**
 * The pure navigation-stack data structure behind {@link DialogRouter} - no Minecraft types, no
 * rendering. Ported unchanged from the {@code dialog-test} exploration mod. The head of the deque
 * is the visible ("top") page.
 *
 * <p>Invariants maintained by every mutator:</p>
 * <ul>
 *   <li>the same page key never appears twice in the stack;</li>
 *   <li>depth never exceeds {@code maxDepth} (oldest entries are dropped first);</li>
 *   <li>navigating to a key already present unwinds to it rather than duplicating it.</li>
 * </ul>
 */
final class NavStack {

    private final Deque<DialogPage> stack = new ArrayDeque<>();

    /**
     * Replaces the stack with {@code page} plus its full parent chain (from {@link DialogPage#parentKey()}),
     * rebuilt from {@code registry}. The page ends up on top. Cycles and missing parents terminate the walk.
     */
    void seed(DialogPage page, Map<String, DialogPage> registry, int maxDepth) {
        Deque<DialogPage> chain = new ArrayDeque<>();
        DialogPage cur = page;
        int guard = 0;
        while (cur != null && guard++ < maxDepth) {
            if (containsKey(chain, cur.key())) {
                break; // cycle
            }
            chain.push(cur);
            String parent = cur.parentKey();
            cur = parent == null ? null : registry.get(parent);
        }
        stack.clear();
        for (DialogPage p : chain) {
            stack.push(p);
        }
        clampDepth(maxDepth);
    }

    /** Replaces the stack with a single root page. */
    void root(DialogPage page) {
        stack.clear();
        stack.push(page);
    }

    /**
     * Navigates to {@code page}: no-op redraw if it is already the top, unwind if it is present deeper,
     * otherwise push on top.
     */
    void push(DialogPage page, int maxDepth) {
        if (!stack.isEmpty() && stack.peek().key().equals(page.key())) {
            return;
        }
        if (containsKey(stack, page.key())) {
            while (!stack.isEmpty() && !stack.peek().key().equals(page.key())) {
                stack.pop();
            }
            return;
        }
        stack.push(page);
        clampDepth(maxDepth);
    }

    /** Swaps the current top for {@code page} at the same depth. */
    void replaceTop(DialogPage page) {
        if (!stack.isEmpty()) {
            stack.pop();
        }
        stack.push(page);
    }

    /** Pops one level. @return {@code true} if a page remains visible afterwards. */
    boolean pop() {
        if (!stack.isEmpty()) {
            stack.pop();
        }
        return !stack.isEmpty();
    }

    /** Unwinds to the bottom-most page. @return {@code true} if a page remains visible afterwards. */
    boolean home() {
        while (stack.size() > 1) {
            stack.pop();
        }
        return !stack.isEmpty();
    }

    void clear() {
        stack.clear();
    }

    DialogPage peek() {
        return stack.peek();
    }

    int size() {
        return stack.size();
    }

    boolean isEmpty() {
        return stack.isEmpty();
    }

    /** Page keys, top-first. */
    List<String> keys() {
        List<String> out = new ArrayList<>(stack.size());
        for (DialogPage p : stack) {
            out.add(p.key());
        }
        return out;
    }

    private void clampDepth(int maxDepth) {
        while (stack.size() > maxDepth) {
            stack.removeLast();
        }
    }

    private static boolean containsKey(Deque<DialogPage> deque, String key) {
        for (DialogPage p : deque) {
            if (p.key().equals(key)) {
                return true;
            }
        }
        return false;
    }
}
