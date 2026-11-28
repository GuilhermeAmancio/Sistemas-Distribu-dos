package br.ufs.dcomp.ChatRabbitMQ;

import com.google.protobuf.InvalidProtocolBufferException;
import com.rabbitmq.client.AMQP;
import com.rabbitmq.client.Channel;
import com.rabbitmq.client.Connection;
import com.rabbitmq.client.ConnectionFactory;
import com.rabbitmq.client.DefaultConsumer;
import com.rabbitmq.client.Envelope;

import java.io.IOException;
import java.nio.file.FileAlreadyExistsException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.nio.file.StandardOpenOption;
import java.util.function.Consumer;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Base64;
import java.net.URI;
import java.net.URLEncoder;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;

import com.google.gson.JsonArray;
import com.google.gson.JsonElement;
import com.google.gson.JsonObject;
import com.google.gson.JsonParser;

public class RabbitMQService {

    private static final String TIPO_PROTOBUF = "application/x-protobuf";

    private static final String SUFIXO_ARQUIVOS = ".arquivos";

    private static final Path PASTA_RECEBIDOS =
            Paths.get("arquivos_recebidos")
                    .toAbsolutePath()
                    .normalize();

    private final String host;
    private final String username;
    private final String password;
    private final String usernameUsuario;

    private Connection connection;
    private Channel channel;
    private Channel receiveChannel;
    private Channel fileSendChannel;
    private Channel fileReceiveChannel;

    public RabbitMQService(
            String host,
            String username,
            String password,
            String usernameUsuario) {

        this.host = host;
        this.username = username;
        this.password = password;
        this.usernameUsuario = usernameUsuario;
    }

    /**
     * Estabelece a conexão com o RabbitMQ e cria os canais
     * de envio e recebimento.
     */
    public void conectar() throws Exception {
        ConnectionFactory factory = new ConnectionFactory();
        factory.setHost(host);
        factory.setPort(5672);
        factory.setUsername(username);
        factory.setPassword(password);
        factory.setVirtualHost("/");
        factory.setConnectionTimeout(10000);
        
        connection = factory.newConnection();
        channel = connection.createChannel();
        receiveChannel = connection.createChannel();
        fileSendChannel = connection.createChannel();
        fileReceiveChannel = connection.createChannel();

        System.out.println("Conectado ao RabbitMQ.");
    }

    /**
     * Cria a fila do usuário.
     */
    public void criarFilaUsuario() throws IOException {
        verificarConexao();
        channel.queueDeclare(
                usernameUsuario,
                true,
                false,
                false,
                null
        );
        channel.queueDeclare(
                usernameUsuario + SUFIXO_ARQUIVOS,
                true,
                false,
                false,
                null
        );
        System.out.println("Filas criadas para: " + usernameUsuario);
    }

    /**
     * Envia uma mensagem de texto para a fila do destinatário.
     */
    public void enviarMensagem(
            String destinatario,
            String texto) throws IOException {

        verificarConexao();

        String mensagem = MensagemTextoFormatada.criar(
                usernameUsuario,
                destinatario,
                texto
        );

        AMQP.BasicProperties propriedades =
                new AMQP.BasicProperties.Builder()
                        .contentType("text/plain")
                        .contentEncoding("UTF-8")
                        .deliveryMode(2)
                        .build();

        channel.basicPublish(
                "",
                destinatario,
                propriedades,
                mensagem.getBytes(StandardCharsets.UTF_8)
        );
    }

    /**
     * Envia uma mensagem de texto para um grupo.
     */
    public void enviarMensagemGrupo(
            String nomeGrupo,
            String texto) throws IOException {

        verificarConexao();

        byte[] payload = MensagemCodec.serializarTexto(
                usernameUsuario,
                nomeGrupo,
                texto
        );

        AMQP.BasicProperties propriedades =
                new AMQP.BasicProperties.Builder()
                        .contentType(TIPO_PROTOBUF)
                        .contentEncoding("UTF-8")
                        .deliveryMode(2)
                        .build();

        channel.basicPublish(
                nomeGrupo,
                "",
                propriedades,
                payload
        );
    }

    /**
     * Publica uma mensagem Protobuf contendo um arquivo.
     *
     * Os dados devem conter a mensagem serializada pelo MensagemCodec.
     */
    public void enviarArquivo(
            String destinatario,
            byte[] dados) throws IOException {

        verificarConexao();

        if (dados == null || dados.length == 0) {
            throw new IOException(
                    "Não é possível enviar um arquivo vazio ou sem dados."
            );
        }

        AMQP.BasicProperties propriedades =
                new AMQP.BasicProperties.Builder()
                        .contentType(TIPO_PROTOBUF)
                        .deliveryMode(2)
                        .build();

        fileSendChannel.basicPublish(
                "",
                destinatario + SUFIXO_ARQUIVOS,
                propriedades,
                dados
        );
    }

    /**
     * Publica uma mensagem Protobuf contendo um arquivo para um grupo.
     * Utiliza o exchange do tipo fanout correspondente ao grupo.
     */
    public void enviarArquivoGrupo(
            String nomeGrupo,
            byte[] dados) throws IOException {

        verificarConexao();

        if (dados == null || dados.length == 0) {
            throw new IOException(
                    "Não é possível enviar um arquivo vazio ou sem dados."
            );
        }

        AMQP.BasicProperties propriedades =
                new AMQP.BasicProperties.Builder()
                        .contentType(TIPO_PROTOBUF)
                        .deliveryMode(2)
                        .build();

        fileSendChannel.basicPublish(
                nomeGrupo + SUFIXO_ARQUIVOS,
                "",
                propriedades,
                dados
        );
    }

    public void criarExchangeGrupo(String nomeGrupo) throws IOException {
        verificarConexao();
        channel.exchangeDeclare(nomeGrupo, "fanout", true);
        channel.exchangeDeclare(nomeGrupo + SUFIXO_ARQUIVOS, "fanout", true);
    }

    public void adicionarUsuarioAoExchange(String usuario, String nomeGrupo) throws IOException {
        verificarConexao();
        channel.queueBind(usuario, nomeGrupo, "");
        channel.queueBind(usuario + SUFIXO_ARQUIVOS, nomeGrupo + SUFIXO_ARQUIVOS, "");
    }

    public void removerUsuarioDoExchange(String usuario, String nomeGrupo) throws IOException {
        verificarConexao();
        channel.queueUnbind(usuario, nomeGrupo, "");
        channel.queueUnbind(usuario + SUFIXO_ARQUIVOS, nomeGrupo + SUFIXO_ARQUIVOS, "");
    }

    public void removerExchangeGrupo(String nomeGrupo) throws IOException {
        verificarConexao();
        channel.exchangeDelete(nomeGrupo);
        channel.exchangeDelete(nomeGrupo + SUFIXO_ARQUIVOS);
    }

    public java.util.Set<String> listarUsuariosDoGrupo(String nomeGrupo) throws IOException {
        return new ManagementApi(host, username, password).listUsers(nomeGrupo);
    }

    /**
     * Registra o consumidor da fila do usuário.
     *
     * Mensagens Protobuf são interpretadas como arquivos.
     * Mensagens textuais continuam sendo entregues ao consumidor
     * no formato original.
     */
    public void receberMensagens(
            Consumer<String> consumidor) throws IOException {

        verificarConexao();

        com.rabbitmq.client.Consumer rabbitConsumer =
                new DefaultConsumer(receiveChannel) {

                    @Override
                    public void handleDelivery(
                            String consumerTag,
                            Envelope envelope,
                            AMQP.BasicProperties properties,
                            byte[] body) throws IOException {

                        String tipoConteudo = properties.getContentType();

                        if (TIPO_PROTOBUF.equals(tipoConteudo)) {
                            processarMensagemProtobuf(body, consumidor);
                        } else {
                            String mensagem = new String(
                                    body,
                                    StandardCharsets.UTF_8
                            );
                            consumidor.accept(mensagem);
                        }
                    }
                };

        receiveChannel.basicConsume(
                usernameUsuario,
                true,
                rabbitConsumer
        );

        // Consumidor da fila de arquivos, em um canal separado.
        fileReceiveChannel.basicConsume(
                usernameUsuario + SUFIXO_ARQUIVOS,
                true,
                new DefaultConsumer(fileReceiveChannel) {
                    @Override
                    public void handleDelivery(
                            String consumerTag,
                            Envelope envelope,
                            AMQP.BasicProperties properties,
                            byte[] body) throws IOException {

                        processarMensagemProtobuf(body, consumidor);
                    }
                }
        );
    }

    /**
     * Desserializa a mensagem Protobuf, extrai os metadados
     * e salva o conteúdo do arquivo recebido.
     */
    private void processarMensagemProtobuf(
            byte[] dados,
            Consumer<String> consumidor) {

        try {
            ChatProtocol.Mensagem mensagem =
                    MensagemCodec.desserializar(dados);

            if (!mensagem.hasConteudo()) {
                consumidor.accept(
                        "Erro: a mensagem recebida não possui conteúdo."
                );
                return;
            }

            ChatProtocol.Conteudo conteudo = mensagem.getConteudo();

            String nomeArquivo = conteudo.getNome();
            String tipoMime = conteudo.getTipo();

            if (nomeArquivo == null || nomeArquivo.isBlank()) {
                if (!conteudo.getCorpo().isEmpty() && (tipoMime == null || tipoMime.equals("text/plain"))) {
                    String texto = conteudo.getCorpo().toString(StandardCharsets.UTF_8);
                    String dataHora = mensagem.getData() + " às " + mensagem.getHora();
                    String grupo = mensagem.getGrupo();
                    String emissor = mensagem.getEmissor();

                    if (!grupo.isEmpty()) {
                        consumidor.accept("(" + dataHora + ") #" + grupo + " <=> @" + emissor + " diz: " + texto);
                    } else {
                        consumidor.accept("(" + dataHora + ") @" + emissor + " diz: " + texto);
                    }
                    return;
                }
            }

            /*
             * Obtém somente o nome final do arquivo.
             * Isso impede que o remetente escolha outro diretório
             * por meio do nome enviado.
             */
            Path nomeSeguro = Paths.get(nomeArquivo).getFileName();

            if (nomeSeguro == null
                    || nomeSeguro.toString().isBlank()
                    || nomeSeguro.toString().equals(".")
                    || nomeSeguro.toString().equals("..")) {

                consumidor.accept("Erro: nome de arquivo inválido.");
                return;
            }

            Path destino = salvarSemSobrescrever(nomeSeguro.toString(), conteudo.getCorpo().toByteArray());

            String dataHora = mensagem.getData() + " às " + mensagem.getHora();
            String remetente = mensagem.getEmissor();
            String grupo = mensagem.getGrupo();

            if (!grupo.isEmpty()) {
                consumidor.accept("(" + dataHora + ") Arquivo \"" + nomeSeguro + "\" recebido do grupo #" + grupo + " por @" + remetente + " !");
            } else {
                consumidor.accept("(" + dataHora + ") Arquivo \"" + nomeSeguro + "\" recebido de @" + remetente + " !");
            }
            consumidor.accept("[Arquivo salvo em] " + destino);

        } catch (InvalidProtocolBufferException e) {
            String erro = "Erro: nao foi possivel interpretar a mensagem recebida. ";
            System.err.println(erro + " Detalhes: " + e.getMessage());
            consumidor.accept(erro);
        } catch (IOException e) {
            String erro = "Erro ao salvar o arquivo recebido: " + e.getMessage();
            System.err.println(erro);
            consumidor.accept(erro);
        } catch (RuntimeException e) {
            String erro = "Erro ao processar o conteudo recebido: " + e.getMessage();
            System.err.println(erro);
            consumidor.accept(erro);
        }
    }

    private Path salvarSemSobrescrever(String nomeArquivo, byte[] bytes) throws IOException {
        Files.createDirectories(PASTA_RECEBIDOS);

        Path nomePath = Paths.get(nomeArquivo).getFileName();
        if (nomePath == null || nomePath.toString().isBlank()) {
            throw new IOException("Nome de arquivo invalido.");
        }

        String nome = nomePath.toString();
        int ponto = nome.lastIndexOf('.');
        String base = (ponto > 0) ? nome.substring(0, ponto) : nome;
        String extensao = (ponto > 0) ? nome.substring(ponto) : "";

        for (int contador = 0; ; contador ++) {
            String nomeCandidato = contador == 0
                    ? nome
                    : base + " (" + contador + ")" + extensao;

            Path destino = PASTA_RECEBIDOS.resolve(nomeCandidato).normalize();
            if (!destino.startsWith(PASTA_RECEBIDOS)) {
                throw new IOException("Caminho de destino invalido.");
            }

            try {
                Files.write(
                    destino,
                    bytes,
                    StandardOpenOption.CREATE_NEW,
                    StandardOpenOption.WRITE
                );
                return destino;
            } catch (FileAlreadyExistsException e) {
                //ja existe, tenta o prox nome disponivel
            }
        }
    }

    /**
     * Retorna o nome do usuário conectado.
     */
    public String getUsernameUsuario() {
        return usernameUsuario;
    }

    /**
     * Verifica se a conexão e o canal de envio estão disponíveis.
     */
    private void verificarConexao() throws IOException {
        if (connection == null || !connection.isOpen()) {
            throw new IOException("Não existe uma conexão ativa com o RabbitMQ.");
        }
        if (channel == null || !channel.isOpen()) {
            throw new IOException("O canal de envio do RabbitMQ não está disponível.");
        }
        if (receiveChannel == null || !receiveChannel.isOpen()) {
            throw new IOException("O canal de recebimento do RabbitMQ não está disponível.");
        }
    }

    /**
     * Fecha os canais e a conexão com o RabbitMQ.
     */
    public void fechar() {
        try {
            if (channel != null && channel.isOpen()) {
                channel.close();
            }
            if (receiveChannel != null && receiveChannel.isOpen()) {
                receiveChannel.close();
            }
            if (fileSendChannel != null && fileSendChannel.isOpen()) {
                fileSendChannel.close();
            }
            if (fileReceiveChannel != null && fileReceiveChannel.isOpen()) {
                fileReceiveChannel.close();
            }
            if (connection != null && connection.isOpen()) {
                connection.close();
            }
        } catch (Exception e) {
            e.printStackTrace();
        }
    }

    public List<String> listarGruposUsuarios() throws IOException, InterruptedException{
        String usuario = URLEncoder.encode(usernameUsuario, StandardCharsets.UTF_8).replace("+", "%20");

        String url = "http://" + host + ":8080/api/queues/%2F/" + usuario + "/bindings";
        String credenciais = username + ":" + password;
        String autenticacao = Base64.getEncoder().encodeToString(credenciais.getBytes(StandardCharsets.UTF_8));

        HttpClient client = HttpClient.newHttpClient();
        HttpRequest request = HttpRequest.newBuilder()
            .uri(URI.create(url))
            .header("Authorization", "Basic " + autenticacao)
            .header("Accept", "application/json")
            .GET()
            .build();

        HttpResponse<String> response = client.send(request, HttpResponse.BodyHandlers.ofString());

        if(response.statusCode() != 200) {
            throw new IOException("Erro ao consultar os grupos. HTTP " + response.statusCode() + ": " + response.body());
        }

        JsonArray bindings = JsonParser.parseString(response.body()).getAsJsonArray();

        List<String> grupos = new ArrayList<>();

        for (JsonElement elemento : bindings) {
            JsonObject binding = elemento.getAsJsonObject();
            String origem = binding.get("source").getAsString();
            String destino = binding.get("destination").getAsString();
            String tipoDestino = binding.get("destination_type").getAsString();

            if(!origem.isEmpty() && destino.equals(usernameUsuario) && tipoDestino.equals("queue")) {
                if (!grupos.contains(origem)) {
                    grupos.add(origem);
                }
            }
        }

        Collections.sort(grupos);
        return grupos;

    }
}