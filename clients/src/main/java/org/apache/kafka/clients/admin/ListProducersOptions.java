package org.apache.kafka.clients.admin;

import java.util.Collection;
import java.util.Collections;

public class ListProducersOptions extends AbstractOptions<ListProducersOptions> {
    private Collection<String> topics = Collections.emptyList();

    public ListProducersOptions topics(Collection<String> topics) {
        this.topics = topics;
        return this;
    }

    public Collection<String> topics() {
        return topics;
    }
}
