package dev.rustsms.gateway;

import android.Manifest;
import android.app.Activity;
import android.app.NotificationManager;
import android.content.ComponentName;
import android.content.Intent;
import android.content.pm.PackageManager;
import android.os.Bundle;
import android.provider.Settings;
import android.widget.TextView;

import java.net.Inet4Address;
import java.net.InetAddress;
import java.net.NetworkInterface;
import java.util.Collections;

/** Asks for permissions, starts the service, shows how to reach the API. */
public class MainActivity extends Activity {
    private static final String[] PERMS = {
            Manifest.permission.SEND_SMS,
            Manifest.permission.RECEIVE_SMS,
            Manifest.permission.POST_NOTIFICATIONS,
    };

    private TextView view;

    @Override
    protected void onCreate(Bundle state) {
        super.onCreate(state);
        view = new TextView(this);
        view.setTextSize(16);
        view.setPadding(48, 96, 48, 48);
        view.setTextIsSelectable(true);
        setContentView(view);

        boolean missing = false;
        for (String p : PERMS) {
            if (checkSelfPermission(p) != PackageManager.PERMISSION_GRANTED) missing = true;
        }
        if (missing) requestPermissions(PERMS, 1);
        else start();
    }

    @Override
    public void onRequestPermissionsResult(int code, String[] perms, int[] results) {
        start();
    }

    private void start() {
        startForegroundService(new Intent(this, GatewayService.class));
        String[] cred = GatewayService.credentials(this);
        StringBuilder sb = new StringBuilder("Rust SMS Gateway\n\n");
        sb.append("Port: ").append(GatewayService.PORT).append('\n');
        sb.append("User: ").append(cred[0]).append('\n');
        sb.append("Pass: ").append(cred[1]).append("\n\nAddresses:\n");
        try {
            for (NetworkInterface ni : Collections.list(NetworkInterface.getNetworkInterfaces())) {
                for (InetAddress a : Collections.list(ni.getInetAddresses())) {
                    if (a instanceof Inet4Address && !a.isLoopbackAddress()) {
                        sb.append("  http://").append(a.getHostAddress()).append(':')
                                .append(GatewayService.PORT).append("  (").append(ni.getName()).append(")\n");
                    }
                }
            }
        } catch (Exception ignored) { }
        boolean listening = getSystemService(NotificationManager.class).isNotificationListenerAccessGranted(
                new ComponentName(this, BankNotificationListener.class));
        sb.append("\nNotification access: ").append(listening ? "on" : "off (tap here to turn it on)");
        if (!listening) {
            view.setOnClickListener(v -> startActivity(
                    new Intent(Settings.ACTION_NOTIFICATION_LISTENER_SETTINGS)));
        }
        if (checkSelfPermission(Manifest.permission.SEND_SMS) != PackageManager.PERMISSION_GRANTED) {
            sb.append("\nSEND_SMS not granted: sending will fail.");
        }
        view.setText(sb.toString());
    }
}
