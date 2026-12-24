package com.redislabs.provider.redis.util

import java.security.cert.CertificateException
import javax.net.ssl.SSLHandshakeException

import com.redislabs.provider.redis.RedisEndpoint
import com.redislabs.provider.redis.env.{RedisContainers, RedisStandaloneSSLEnv}
import com.redislabs.provider.redis.util.ConnectionUtils.withConnection
import org.apache.spark.sql.redis.stream.RedisSource
import org.scalatest.{FunSuite, Matchers}
import redis.clients.jedis.StreamEntryID
import redis.clients.jedis.exceptions.JedisConnectionException

import scala.collection.JavaConverters._

/**
  * @author The Viet Nguyen
  */
class ConnectionSSLUtilsTest extends FunSuite with Matchers with RedisStandaloneSSLEnv {

  test("TLS connects when the certificate covers the endpoint IP") {
    val endpoint = RedisEndpoint(redisHost, redisPort, auth = redisAuth, ssl = true)
    withConnection(endpoint.connect())(_.ping()) shouldBe "PONG"
  }

  test("TLS accepts a matching DNS name and rejects an IP absent from the same trusted certificate") {
    val port = RedisContainers.dnsOnlyTlsPort.getOrElse(cancel("The DNS-only TLS fixture requires Testcontainers"))
    val endpoint = RedisEndpoint("localhost", port, auth = redisAuth, ssl = true)
    withConnection(endpoint.connect())(_.ping()) shouldBe "PONG"

    val error = intercept[JedisConnectionException] {
      withConnection(endpoint.copy(host = redisHost).connect())(_.ping())
    }
    val causes = Iterator.iterate[Throwable](error)(_.getCause).takeWhile(_ != null).toList
    causes.exists(_.isInstanceOf[SSLHandshakeException]) shouldBe true
    val certificateError = causes.collectFirst { case e: CertificateException => e }.get
    certificateError.getMessage should include (redisHost)
  }

  test("streamLastId") {
    val streamKey = TestUtils.generateRandomKey()
    val conn = redisConfig.connectionForKey(streamKey)
    val data = Map("key" -> "value").asJava
    val entryId = conn.xadd(streamKey, new StreamEntryID(0, 1), data)
    RedisSource.streamLastId(conn, streamKey) shouldBe entryId.toString
  }
}
