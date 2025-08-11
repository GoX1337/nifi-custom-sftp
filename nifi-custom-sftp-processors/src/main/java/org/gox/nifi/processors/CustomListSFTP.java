package org.gox.nifi.processors;

import org.apache.nifi.annotation.behavior.*;
import org.apache.nifi.annotation.documentation.CapabilityDescription;
import org.apache.nifi.annotation.documentation.Tags;
import org.apache.nifi.components.PropertyDescriptor;
import org.apache.nifi.flowfile.FlowFile;
import org.apache.nifi.processor.AbstractProcessor;
import org.apache.nifi.processor.ProcessContext;
import org.apache.nifi.processor.ProcessSession;
import org.apache.nifi.processor.ProcessorInitializationContext;
import org.apache.nifi.processor.Relationship;
import org.apache.nifi.processor.exception.ProcessException;
import org.apache.nifi.processor.util.StandardValidators;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

@Tags({"custom", "transform", "process"})
@CapabilityDescription("Custom processor qui traite des FlowFiles en entrée")
@ReadsAttributes({
        @ReadsAttribute(attribute = "filename", description = "Nom du fichier"),
        @ReadsAttribute(attribute = "mime.type", description = "Type MIME du contenu")
})
@WritesAttributes({
        @WritesAttribute(attribute = "custom.processed", description = "Indique si le fichier a été traité"),
        @WritesAttribute(attribute = "custom.timestamp", description = "Timestamp du traitement")
})
@InputRequirement(InputRequirement.Requirement.INPUT_REQUIRED)
public class CustomListSFTP extends AbstractProcessor {

    public static final PropertyDescriptor MY_PROPERTY = new PropertyDescriptor
            .Builder().name("MY_PROPERTY")
            .displayName("My property")
            .description("Example Property")
            .required(true)
            .addValidator(StandardValidators.NON_EMPTY_VALIDATOR)
            .build();

    public static final Relationship MY_RELATIONSHIP = new Relationship.Builder()
            .name("MY_RELATIONSHIP")
            .description("Example relationship")
            .build();


    private List<PropertyDescriptor> descriptors;
    private Set<Relationship> relationships;

    @Override
    protected void init(final ProcessorInitializationContext context) {
        descriptors = new ArrayList<>();
        descriptors.add(MY_PROPERTY);
        descriptors = Collections.unmodifiableList(descriptors);

        relationships = new HashSet<>();
        relationships.add(MY_RELATIONSHIP);
        relationships = Collections.unmodifiableSet(relationships);
    }

    @Override
    public void onTrigger(final ProcessContext context, final ProcessSession session) throws ProcessException {
        // Récupérer un FlowFile
        FlowFile flowFile = session.get();
        if (flowFile == null) {
            return;
        }

        try {
            // Récupérer les propriétés
            final String prefix = context.getProperty("PREFIX").getValue();
            final String suffix = context.getProperty("SUFFIX").getValue();

            // Transformer le contenu
            flowFile = session.write(flowFile, (inputStream, outputStream) -> {
                // Lire le contenu original
                byte[] buffer = new byte[1024];
                StringBuilder originalContent = new StringBuilder();
                int bytesRead;
                while ((bytesRead = inputStream.read(buffer)) != -1) {
                    originalContent.append(new String(buffer, 0, bytesRead, StandardCharsets.UTF_8));
                }

                // Créer le nouveau contenu
                String transformedContent = prefix + originalContent.toString() + suffix;

                // Écrire le nouveau contenu
                outputStream.write(transformedContent.getBytes(StandardCharsets.UTF_8));
            });

            // Ajouter des attributs
            flowFile = session.putAttribute(flowFile, "processed.timestamp", String.valueOf(System.currentTimeMillis()));
            flowFile = session.putAttribute(flowFile, "processed.by", "SimpleTransformProcessor");

            // Envoyer vers SUCCESS
            session.transfer(flowFile, MY_RELATIONSHIP);

            getLogger().info("FlowFile {} traité avec succès", flowFile.getAttribute("filename"));

        } catch (Exception e) {
            getLogger().error("Erreur lors du traitement: {}", e.getMessage(), e);
        }
    }

    @Override
    public final List<PropertyDescriptor> getSupportedPropertyDescriptors() {
        return descriptors;
    }

    @Override
    public Set<Relationship> getRelationships() {
        return relationships;
    }
}