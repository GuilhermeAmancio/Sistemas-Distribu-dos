package br.ufs.dcomp.ChatRabbitMQ;

import com.google.gson.JsonArray;
import com.google.gson.JsonElement;
import com.google.gson.JsonObject;
import com.google.gson.JsonParser;

import java.io.IOException;
import java.io.InputStreamReader;
import java.io.Reader;
import java.net.HttpURLConnection;
import java.net.URL;
import java.net.URLEncoder;
import java.nio.charset.StandardCharsets;
import java.util.Base64;
import java.util.LinkedHashSet;
import java.util.Set;

public class ManagementApi {

    private final String host;
    private final String auth;

    public ManagementApi(String host, String user, String password) {
        this.host = host;
        this.auth = "Basic " + Base64.getEncoder()
                .encodeToString((user + ":" + password).getBytes(StandardCharsets.UTF_8));
    }

    // Usuários = filas ligadas ao exchange do grupo.
    public Set<String> listUsers(String grupo) throws IOException {
        JsonArray bindings = get("/exchanges/%2F/" + codificar(grupo) + "/bindings/source");
        Set<String> usuarios = new LinkedHashSet<>();

        for (JsonElement e : bindings) {
            JsonObject binding = e.getAsJsonObject();

            if (binding.get("destination_type").getAsString().equals("queue")) {
                usuarios.add(binding.get("destination").getAsString());
            }
        }
        return usuarios;
    }

    // Grupos = exchanges ligados à fila de texto do usuário.
    public Set<String> listGroups(String usuario) throws IOException {
        JsonArray bindings = get("/queues/%2F/" + codificar(usuario) + "/bindings");
        Set<String> grupos = new LinkedHashSet<>();

        for (JsonElement e : bindings) {
            String origem = e.getAsJsonObject().get("source").getAsString();

            if (!origem.isEmpty()) { // ignora o exchange padrão
                grupos.add(origem);
            }
        }
        return grupos;
    }

    private JsonArray get(String caminho) throws IOException {
        // %2F é o vhost "/"
        URL url = new URL("http://" + host + ":15672/api" + caminho);

        HttpURLConnection conn = (HttpURLConnection) url.openConnection();
        conn.setRequestProperty("Authorization", auth);
        conn.setConnectTimeout(5000);
        conn.setReadTimeout(5000);

        try {
            int status = conn.getResponseCode();

            if (status == 404) {
                throw new IOException("Grupo ou usuário não encontrado.");
            }
            if (status != 200) {
                throw new IOException("Erro HTTP " + status);
            }

            try (Reader reader = new InputStreamReader(
                    conn.getInputStream(), StandardCharsets.UTF_8)) {
                return JsonParser.parseReader(reader).getAsJsonArray();
            }
        } finally {
            conn.disconnect();
        }
    }

    private static String codificar(String valor) throws IOException {
        return URLEncoder.encode(valor, "UTF-8").replace("+", "%20");
    }
}