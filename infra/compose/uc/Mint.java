// Sign a Unity Catalog OSS access token for a user, as the server's token exchange does
// (SecurityContext.createAccessToken): issuer "internal", subject = the user's email, type ACCESS,
// signed RS512 with the server's own key. Locally there is no identity provider to exchange a
// token from; what the spike tests (which grants allow what) doesn't depend on how the token
// was obtained. Run inside the uc container, on the server's classpath: make twin-sql-as signs
// the role users' tokens with it (ADR 0012); spike 3 ran it inside uc-auth.
import com.auth0.jwt.JWT;
import com.auth0.jwt.algorithms.Algorithm;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.KeyFactory;
import java.security.interfaces.RSAPrivateKey;
import java.security.interfaces.RSAPublicKey;
import java.security.spec.PKCS8EncodedKeySpec;
import java.security.spec.X509EncodedKeySpec;
import java.util.Date;
import java.util.UUID;

public class Mint {
  public static void main(String[] args) throws Exception {
    Path conf = Path.of("/home/unitycatalog/etc/conf");
    KeyFactory rsa = KeyFactory.getInstance("RSA");
    RSAPrivateKey privateKey = (RSAPrivateKey) rsa.generatePrivate(
        new PKCS8EncodedKeySpec(Files.readAllBytes(conf.resolve("private_key.der"))));
    RSAPublicKey publicKey = (RSAPublicKey) rsa.generatePublic(
        new X509EncodedKeySpec(Files.readAllBytes(conf.resolve("public_key.der"))));
    String keyId = Files.readString(conf.resolve("key_id.txt")).trim();
    System.out.println(JWT.create()
        .withKeyId(keyId)
        .withIssuer("internal")
        .withSubject(args[0])
        .withClaim("type", "ACCESS")
        .withIssuedAt(new Date())
        .withJWTId(UUID.randomUUID().toString())
        .sign(Algorithm.RSA512(publicKey, privateKey)));
  }
}
