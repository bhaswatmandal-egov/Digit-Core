package digit.repository;

import digit.web.models.BoundaryRelation;
import digit.web.models.BoundaryRelationshipDTO;
import digit.web.models.BoundaryRelationshipRequest;
import digit.web.models.BoundaryRelationshipRequestDTO;
import digit.web.models.BoundaryRelationshipSearchCriteria;
import java.util.List;

public interface BoundaryRelationshipRepository {

    public void create(BoundaryRelationshipRequest boundaryRelationshipRequest);

    /**
     * Synchronously persists the given validated and enriched boundary relationships within a
     * single database transaction (atomic committed write). Throws if the batch cannot be
     * committed, in which case no record from the batch is persisted.
     *
     * @param boundaryRelationships validated and enriched relationships to persist
     */
    public void createBulk(List<BoundaryRelation> boundaryRelationships);

    public void update(BoundaryRelationshipRequestDTO boundaryRelationshipRequest);

    public List<BoundaryRelationshipDTO> search(BoundaryRelationshipSearchCriteria boundaryRelationshipSearchCriteria);

}
