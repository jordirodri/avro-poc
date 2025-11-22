package org.example;

import org.apache.avro.file.CodecFactory;
import org.apache.beam.sdk.Pipeline;
import org.apache.beam.sdk.extensions.avro.coders.AvroCoder;
import org.apache.beam.sdk.extensions.avro.io.AvroIO;
import org.apache.beam.sdk.options.PipelineOptionsFactory;
import org.apache.beam.sdk.transforms.Create;

import java.math.BigDecimal;


public class PersonAvroWriterPipeline {
    public static void main(String[] args) {
        write();
    }

    public static void write() {
        String[] args = {};

        Pipeline p = Pipeline.create(PipelineOptionsFactory.fromArgs(args).withValidation().create());

        CustomDatumFactory<Person> factory = new CustomDatumFactory<>(Person.class);

        Person p1 = Person.newBuilder().setName("Alice").setAmount(new BigDecimal("123.45")).build();

        //AvroCoder<Person> coder = AvroCoder.of(factory, p1.getSchema());

        CodecFactory codecFactory = CodecFactory.snappyCodec();

        p.apply("CreatePersons", Create.of(p1)
                        //.withCoder(coder)
                )
                .apply("WriteAvro", AvroIO.write(Person.class)
                        .withCodec(codecFactory)
                        .withDatumWriterFactory(factory)
                        .to("output/persons")
                        .withSuffix(".avro")
                        .withoutSharding());

        p.run().waitUntilFinish();
    }
}
