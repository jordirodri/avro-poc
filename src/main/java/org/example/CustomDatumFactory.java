// java
package org.example;

import org.apache.avro.Conversions;
import org.apache.avro.Schema;
import org.apache.avro.io.DatumReader;
import org.apache.avro.io.DatumWriter;
import org.apache.avro.reflect.ReflectData;
import org.apache.avro.reflect.ReflectDatumReader;
import org.apache.avro.reflect.ReflectDatumWriter;
import org.apache.avro.specific.SpecificDatumReader;
import org.apache.avro.specific.SpecificDatumWriter;
import org.apache.avro.specific.SpecificRecord;
import org.apache.beam.sdk.extensions.avro.io.AvroDatumFactory;
import org.apache.beam.sdk.extensions.avro.schemas.utils.AvroUtils;
import org.checkerframework.checker.initialization.qual.Initialized;
import org.checkerframework.checker.nullness.qual.NonNull;
import org.checkerframework.checker.nullness.qual.UnknownKeyFor;

import java.io.Serializable;

/*
  Implementación ejemplo de AvroDatumFactory.  
  Ajustar los detalles de read/write a las clases Avro/Reflect que uses en tu proyecto.
*/
public class CustomDatumFactory<T> extends AvroDatumFactory<T> implements Serializable {
    private final Class<T> type;

    public CustomDatumFactory(Class<T> type) {
        super(type);
        this.type = type;
    }

    @Override
    public Class<T> getType() {
        return type;
    }


    public @UnknownKeyFor @NonNull @Initialized DatumWriter<T> apply(@UnknownKeyFor @NonNull @Initialized Schema writer) {
        ReflectData data = new ReflectData(this.type.getClassLoader());
        AvroUtils.addLogicalTypeConversions(data);
        data.addLogicalTypeConversion(new Conversions.DecimalConversion());
        //return new ReflectDatumWriter(writer, data);

        if (SpecificRecord.class.isAssignableFrom(type)) {
            return new SpecificDatumWriter<>(writer, data);
        } else {
            return new ReflectDatumWriter<>(writer, data);
        }
    }

    // Crea un DatumReader para writerSchema / readerSchema
    @Override
    public DatumReader<T> apply(Schema writerSchema, Schema readerSchema) {

        ReflectData data = new ReflectData(this.type.getClassLoader());
        AvroUtils.addLogicalTypeConversions(data);
        data.addLogicalTypeConversion(new Conversions.DecimalConversion());
       // return new ReflectDatumReader(writerSchema, readerSchema, data);

        if (SpecificRecord.class.isAssignableFrom(type)) {
            return new SpecificDatumReader<>(writerSchema, readerSchema, data);
        } else {
            return new ReflectDatumReader<>(writerSchema, readerSchema, data);
        }

    }
}