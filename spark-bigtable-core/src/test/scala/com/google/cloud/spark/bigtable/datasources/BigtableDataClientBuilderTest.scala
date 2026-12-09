package com.google.cloud.spark.bigtable.datasources

import com.google.api.gax.core.{CredentialsProvider, GoogleCredentialsProvider}
import com.google.auth.Credentials
import com.google.auth.oauth2.GoogleCredentials
import com.google.cloud.spark.bigtable.Logging
import com.google.cloud.spark.bigtable.datasources.config.BigtableClientConfig
import com.google.cloud.spark.bigtable.fakeserver.{FakeCustomDataService, FakeServerBuilder}
import io.grpc.Server
import org.apache.logging.log4j.core.appender.AbstractAppender
import org.apache.logging.log4j.core.config.{LoggerConfig, Property}
import org.apache.logging.log4j.core.{LogEvent, LoggerContext}
import org.apache.logging.log4j.{Level, LogManager}
import org.scalatest.{BeforeAndAfter, BeforeAndAfterAll}
import org.scalatest.funsuite.AnyFunSuite
import org.slf4j.LoggerFactory

object ConstructorCallTracker {
  var constructorCalls: scala.collection.mutable.Map[Option[Map[String, String]], Int] = scala.collection.mutable.Map()

  def addConstructorCall(params: Option[Map[String, String]]): Unit = {
    val previousValue = constructorCalls.getOrElse(params, 0)
    constructorCalls = constructorCalls.clone() += params -> (previousValue + 1)
  }
}

class DummyCredentials extends GoogleCredentials {
}

class CustomParameterlessAuthProvider extends CredentialsProvider {
  ConstructorCallTracker.addConstructorCall(None)

  override def getCredentials: Credentials = new DummyCredentials
}

class CustomMapParamConstructorAuthProvider(val params: Map[String, String]) extends CredentialsProvider {
  ConstructorCallTracker.addConstructorCall(Some(params))

  override def getCredentials: Credentials = new DummyCredentials
}

class TwoConstructorsAuthProvider(val params: Map[String, String]) extends CredentialsProvider {
  ConstructorCallTracker.addConstructorCall(Some(params))

  def this() = this(Map("param1" -> "default"))

  override def getCredentials: Credentials = new DummyCredentials
}

class BigtableDataClientBuilderTest extends AnyFunSuite
  with BeforeAndAfter
  with BeforeAndAfterAll
  with Logging {

  var customParameterlessAuthProviderFqcn: String = ""
  var customMapParamConstructorAuthProviderFqcn: String = ""
  var twoConstructorsAuthProviderFqcn: String = ""
  private var fakeServer: Server = _

  override def beforeAll(): Unit = {
    customParameterlessAuthProviderFqcn = new CustomParameterlessAuthProvider().getClass.getName
    customMapParamConstructorAuthProviderFqcn = new CustomMapParamConstructorAuthProvider(Map()).getClass.getName
    twoConstructorsAuthProviderFqcn = new TwoConstructorsAuthProvider().getClass.getName
    fakeServer = new FakeServerBuilder().addService(new FakeCustomDataService).start
  }

  override def afterAll(): Unit = {
    fakeServer.shutdownNow()
  }

  before {
    ConstructorCallTracker.constructorCalls.clear()
  }

  // The credentials provider is hidden from the client's interface, so the
  // best we can do is check if our custom provider is instantiated,
  test("Custom authenticator without parameters is instantiated") {
    val sparkConfig = BigtableSparkConfBuilder()
      .setProjectId("some-project")
      .setInstanceId("some-instance")
      .setCustomAuthenticationProvider(customParameterlessAuthProviderFqcn)
      .build()

    val dataClient = BigtableDataClientBuilder.getHandle(sparkConfig.bigtableClientConfig)

    assert(ConstructorCallTracker.constructorCalls.size == 1)
    assert(ConstructorCallTracker.constructorCalls.get(None).contains(1))
  }

  // The credentials provider is hidden from the client's interface, so the
  // best we can do is check if our custom provider is instantiated,
  test("Custom authenticator with parameters is instantiated") {
    val sparkConfig = BigtableSparkConfBuilder()
      .setProjectId("some-project")
      .setInstanceId("some-instance")
      .setCustomAuthenticationProvider(customMapParamConstructorAuthProviderFqcn, Map(("key", "val")))
      .build()

    val dataClient = BigtableDataClientBuilder.getHandle(sparkConfig.bigtableClientConfig)

    assert(ConstructorCallTracker.constructorCalls.size == 1)
    assert(ConstructorCallTracker.constructorCalls.get(Some(Map("key" -> "val"))).contains(1))
  }

  // The credentials provider is hidden from the client's interface, so the
  // best we can do is check if our custom provider is instantiated,
  test("Custom authenticator with parameterless and Map constructor is called with Map constructor") {
    val sparkConfig = BigtableSparkConfBuilder()
      .setProjectId("some-project")
      .setInstanceId("some-instance")
      .setCustomAuthenticationProvider(twoConstructorsAuthProviderFqcn, Map("key" -> "val"))
      .build()

    val dataClient = BigtableDataClientBuilder.getHandle(sparkConfig.bigtableClientConfig)

    assert(ConstructorCallTracker.constructorCalls.size == 1)
    assert(ConstructorCallTracker.constructorCalls.get(Some(Map("key" -> "val"))).contains(1))
  }

  test("Handles share a client only when the provider arguments are equal") {
    val handle = BigtableDataClientBuilder.getHandle(fakeServerClientConfig(Map("key" -> "val")))
    val sameArgsHandle =
      BigtableDataClientBuilder.getHandle(fakeServerClientConfig(Map("key" -> "val")))
    val otherArgsHandle =
      BigtableDataClientBuilder.getHandle(fakeServerClientConfig(Map("key" -> "other-val")))

    try {
      // All three configs print the same masked string, but the cache key is the config.
      assert(handle.getClient() eq sameArgsHandle.getClient())
      assert(handle.getClient() ne otherArgsHandle.getClient())
      assert(
        ConstructorCallTracker.constructorCalls == Map(
          Some(Map("key" -> "val")) -> 1,
          Some(Map("key" -> "other-val")) -> 1
        )
      )
    } finally {
      handle.close()
      sameArgsHandle.close()
      otherArgsHandle.close()
    }
  }

  test("Log messages about a client do not contain the provider argument values") {
    val clientConfig = fakeServerClientConfig(Map("key" -> "do-not-log-me"))

    val messages = captureClientBuilderLogs {
      val handle = BigtableDataClientBuilder.getHandle(clientConfig)
      handle.close()
      // Closing a handle again logs a warning.
      handle.close()
    }

    // Both of these messages print the client config, which holds the provider arguments.
    assert(messages.exists(_.startsWith("Creating a new EnhancedBigtableClient with key = ")))
    assert(messages.exists(_.startsWith("Calling close() more than once on handle with key = ")))
    assert(!messages.exists(_.contains("do-not-log-me")))
  }

  // A client config for the local fake server, so that creating a client needs no network.
  private def fakeServerClientConfig(providerArgs: Map[String, String]): BigtableClientConfig =
    BigtableSparkConfBuilder()
      .fromMap(Map("spark.bigtable.emulator.port" -> fakeServer.getPort.toString))
      .setProjectId("some-project")
      .setInstanceId("some-instance")
      .setCustomAuthenticationProvider(customMapParamConstructorAuthProviderFqcn, providerArgs)
      .build()
      .bigtableClientConfig

  // Runs `body` with DEBUG logging turned on for BigtableDataClientBuilder and returns the
  // messages that it logged. The connector logs through SLF4J, and the capture below uses the
  // Log4j 2 core API, so it sees the messages only while SLF4J is bound to Log4j 2. The Spark
  // 3.5 modules also have slf4j-reload4j on the test classpath, so check the binding first.
  private def captureClientBuilderLogs(body: => Unit): Seq[String] = {
    val slf4jBackend = LoggerFactory.getILoggerFactory.getClass.getName
    assert(
      slf4jBackend.startsWith("org.apache.logging.slf4j."),
      s"This test captures log messages through Log4j 2, but SLF4J is bound to $slf4jBackend"
    )
    val messages = scala.collection.mutable.ArrayBuffer[String]()
    val appender =
      new AbstractAppender("client-builder-log-capture", null, null, true, Property.EMPTY_ARRAY) {
        override def append(event: LogEvent): Unit = messages.synchronized {
          messages += event.getMessage.getFormattedMessage
        }
      }
    val loggerName = BigtableDataClientBuilder.getClass.getName.stripSuffix("$")
    // Additive, so the messages still reach the console like the rest of the test output.
    val loggerConfig = new LoggerConfig(loggerName, Level.DEBUG, true)
    val context = LogManager.getContext(false).asInstanceOf[LoggerContext]

    appender.start()
    loggerConfig.addAppender(appender, null, null)
    context.getConfiguration.addLogger(loggerName, loggerConfig)
    context.updateLoggers()
    try {
      body
    } finally {
      context.getConfiguration.removeLogger(loggerName)
      context.updateLoggers()
      appender.stop()
    }

    messages.synchronized(messages.toList)
  }
}
