package org.apache.kafka.clients.admin;

import java.util.Collection;
import java.util.Collections;

public class ListConsumersOptions extends AbstractOptions<ListConsumersOptions> {
    private Collection<String> topics = Collections.emptyList();

    public ListConsumersOptions topics(Collection<String> topics) {
        this.topics = topics;
        return this;
    }

    public Collection<String> topics() {
        return topics;
    }
}
