package org.example;

import org.apache.beam.sdk.Pipeline;
import org.apache.beam.sdk.extensions.avro.io.AvroIO;
import org.apache.beam.sdk.options.PipelineOptionsFactory;
import org.apache.beam.sdk.transforms.DoFn;
import org.apache.beam.sdk.transforms.ParDo;
import org.apache.beam.sdk.values.PCollection;

public class PersonAvroReaderPipeline {
    public static void main(String[] args) {
        read();
    }

    public static void read() {
        String[] args = {};

        Pipeline p = Pipeline.create(PipelineOptionsFactory.fromArgs(args).withValidation().create());

        // Reusar la fábrica personalizada (debe existir en el proyecto)
        CustomDatumFactory<Person> factory = new CustomDatumFactory<>(Person.class);

        PCollection<Person> persons = p.apply("ReadPersons",
                AvroIO.read(Person.class)
                        .from("output/persons*.avro")
                        .withDatumReaderFactory(factory));

        persons.apply("PrintPersons", ParDo.of(new DoFn<Person, Void>() {
            @ProcessElement
            public void process(@Element Person person) {
                System.out.println(person);
            }
        }));

        p.run().waitUntilFinish();
    }
}