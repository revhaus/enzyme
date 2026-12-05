/*
 * Copyright 2026 Artem Kupchinskiy
 * SPDX-License-Identifier: Apache-2.0
 */
package io.github.revhaus.enzyme

import com.esotericsoftware.kryo.Kryo

import org.apache.spark.serializer.KryoRegistrator
import org.apache.spark.sql.enzyme.EnzymeFeatures

/**
 * Registers the classes Kryo writes for every feature (broadcast: the two relation classes and the read-only
 * copy classes). Needed only with `spark.kryo.registrationRequired=true` (Spark pre-registers its own relation
 * classes, `KryoSerializer.scala:610-612`, not ours):
 *
 * `spark.kryo.registrator=io.github.revhaus.enzyme.EnzymeKryoRegistrator`
 *
 * (a comma-separated list is accepted, so it can be added to an existing registrator). Without
 * `registrationRequired` nothing has to be configured. The broadcast relations are `KryoSerializable` and
 * write the same bytes as their `Externalizable` form.
 */
class EnzymeKryoRegistrator extends KryoRegistrator {
  override def registerClasses(kryo: Kryo): Unit = {
    EnzymeFeatures.all.flatMap(_.kryoClasses).foreach(kryo.register)
  }
}
