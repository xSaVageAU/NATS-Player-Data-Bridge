package savage.natsplayerdata.mixin;

import com.mojang.authlib.GameProfile;
import net.minecraft.network.protocol.common.ServerboundCustomClickActionPacket;
import net.minecraft.server.MinecraftServer;
import net.minecraft.server.network.ServerCommonPacketListenerImpl;
import org.spongepowered.asm.mixin.Final;
import org.spongepowered.asm.mixin.Mixin;
import org.spongepowered.asm.mixin.Shadow;
import org.spongepowered.asm.mixin.injection.At;
import org.spongepowered.asm.mixin.injection.Inject;
import org.spongepowered.asm.mixin.injection.callback.CallbackInfo;
import savage.natsplayerdata.network.CustomClickActionHandler;

/** Ported unchanged from the {@code dialog-test} exploration mod. */
@Mixin(ServerCommonPacketListenerImpl.class)
public abstract class DialogClickMixin {

    @Shadow @Final protected MinecraftServer server;

    @Shadow
    protected abstract GameProfile playerProfile();

    @Inject(method = "handleCustomClickAction", at = @At("HEAD"), cancellable = true)
    private void natsplayerdata$onHandleCustomClickAction(ServerboundCustomClickActionPacket packet, CallbackInfo ci) {
        if (CustomClickActionHandler.handle(this.server, this.playerProfile(), packet.id(), packet.payload())) {
            ci.cancel();
        }
    }
}
