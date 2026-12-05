#  Copyright 2016-2022. Couchbase, Inc.
#  All Rights Reserved.
#
#  Licensed under the Apache License, Version 2.0 (the "License")
#  you may not use this file except in compliance with the License.
#  You may obtain a copy of the License at
#
#      http://www.apache.org/licenses/LICENSE-2.0
#
#  Unless required by applicable law or agreed to in writing, software
#  distributed under the License is distributed on an "AS IS" BASIS,
#  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
#  See the License for the specific language governing permissions and
#  limitations under the License.

from __future__ import annotations

import logging
from functools import wraps
from typing import (TYPE_CHECKING,
                    Any,
                    Callable,
                    Dict,
                    List,
                    Optional,
                    Tuple,
                    Union)

from couchbase.exceptions import (CouchbaseException,
                                  ErrorMapper,
                                  TransactionsErrorContext)
from couchbase.logic.pycbc_core import pycbc_exception as PycbcCoreException
from couchbase.logic.supportability import Supportability
from couchbase.options import (TransactionGetMultiOptions,
                               TransactionGetMultiReplicasFromPreferredServerGroupOptions,
                               TransactionGetOptions,
                               TransactionGetReplicaFromPreferredServerGroupOptions,
                               TransactionInsertOptions,
                               TransactionQueryOptions,
                               TransactionReplaceOptions)
from couchbase.transactions.logic import AttemptContextLogic, TransactionsLogic

from .transaction_get_result import TransactionGetResult
from .transaction_query_results import TransactionQueryResults
from .transaction_result import TransactionResult
from .transactions_get_multi import (TransactionGetMultiReplicasFromPreferredServerGroupResult,
                                     TransactionGetMultiReplicasFromPreferredServerGroupSpec,
                                     TransactionGetMultiResult,
                                     TransactionGetMultiSpec)

if TYPE_CHECKING:
    from couchbase._utils import JSONType
    from couchbase.collection import Collection
    from couchbase.logic.cluster_impl import ClusterImpl
    from couchbase.logic.pycbc_core import transaction_options
    from couchbase.logic.pycbc_core.pycbc_core_types import TransactionsCapsuleType
    from couchbase.options import TransactionOptions
    from couchbase.serializer import Serializer
    from couchbase.transcoder import Transcoder

log = logging.getLogger(__name__)


class BlockingWrapper:
    @classmethod
    def block(cls, return_cls):  # noqa: C901
        def decorator(fn):
            @wraps(fn)
            def wrapped_fn(self, *args, **kwargs):
                try:
                    tc = kwargs.get('transcoder', self._transcoder)
                    ret = fn(self, *args, **kwargs)
                    log.debug('%s returned %s', fn.__name__, ret)
                    if isinstance(ret, Exception):
                        raise ret
                    if isinstance(ret, PycbcCoreException):
                        raise ErrorMapper.build_exception(ret)
                    if return_cls is None:
                        return None
                    if return_cls is TransactionGetResult:
                        retval = return_cls(ret, tc)
                    elif (return_cls is TransactionGetMultiResult
                          or return_cls is TransactionGetMultiReplicasFromPreferredServerGroupResult):
                        retval = return_cls(ret, [spec.transcoder for spec in args[0]], tc)
                    elif return_cls is TransactionQueryResults:
                        retval = return_cls(ret, self._serializer)
                    else:
                        retval = return_cls(ret)
                    return retval
                except CouchbaseException as cb_exc:
                    raise cb_exc
                except Exception as e:
                    raise CouchbaseException(message=str(e), context=TransactionsErrorContext())

            return wrapped_fn
        return decorator


class Transactions(TransactionsLogic):

    def __init__(self, cluster: ClusterImpl) -> None:
        super().__init__(cluster.connection,
                         cluster.cluster_settings.transaction_config,
                         cluster.cluster_settings.default_serializer)

    def run(self,
            txn_logic,                 # type: Callable[[AttemptContext], None]
            transaction_options=None,  # type: Optional[TransactionOptions]
            **kwargs                   # type: Dict[str, Any]
            ) -> TransactionResult:
        """ Run a set of operations within a transaction.

        Args:
            txn_logic (Callable[:class:`~couchbase.transactions.AttemptContext`]): The transaction logic to perform.
            transaction_options (:class:``): Options to override those in the :class:`couchbase.options.TransactionConfig`
                for this transaction only. ** DEPRECATED ** Use transaction_config instead.
            **kwargs (Dict[str, Any]): Override options for this transaction only - currently unimplemented.

        Returns:
            :class:`~couchbase.transactions.TransactionResult`: Results of the transaction.

        Raises:
              :class:`~couchbase.exceptions.TransactionFailed`: If the transaction failed.
              :class:`~couchbase.exceptions.TransactionExpired`: If the transaction expired.
              :class:`~couchbase.exceptions.TransactionCommitAmbiguous`: If the transaction's commit was ambiguous. See
                  :class:`~couchbase.exceptions.TransactionCommitAmbiguous` for a detailed description.

        Examples:
            Transactional update of 2 documents, using :class:`couchbase.options.TransactionConfig` in the cluster::

                doc1_id = "doc1-key"
                doc2_id = "doc2-key"
                coll = cluster.bucket("default").default_collection()

                def txn_logic(ctx):
                    doc1 = ctx.get(coll, doc1_id)
                    doc2 = ctx.get(coll, doc2_id)
                    ctx.update(doc1, {"some_key": f"I'm in {doc1_id}, and updated"})
                    ctx.update(doc2, {"some_key": f"I'm in {doc2_id}, and updated"})

                cluster.transactions.run(txn_logic

        """  # noqa: E501

        opts = None
        if transaction_options:
            opts = transaction_options._base
        if 'per_txn_config' in kwargs:
            Supportability.method_param_deprecated('per_txn_config', 'transaction_options')
            opts = kwargs.pop('per_txn_config', None)

        return super().run(txn_logic, AttemptContext(self._txns, self._transcoder, opts, self._serializer))

    def close(self):
        super().close()
        log.info("transactions closed")


class AttemptContext(AttemptContextLogic):

    def __init__(self,
                 txns,        # type: TransactionsCapsuleType
                 transcoder,  # type: Transcoder
                 opts,        # type: Optional[transaction_options]
                 serializer=None  # type: Optional[Serializer]
                 ):
        super().__init__(txns, transcoder, None, opts, serializer)

    @BlockingWrapper.block(TransactionGetResult)
    def _get(self,
             coll,     # type: Collection
             key,      # type: str
             **kwargs  # type: Dict[str, Any]
             ) -> TransactionGetResult:
        return super().get(coll, key, **kwargs)

    def get(self,
            coll,          # type: Collection
            key,           # type: str
            options=None,  # type: Optional[TransactionGetOptions]
            **kwargs       # type: Dict[str, Any]
            ) -> TransactionGetResult:
        """
        Get a document within this transaction.

        Args:
            coll (:class:`couchbase.collection.Collection`): Collection to use to find the document.
            key (str): document key.
            options (:class:`~couchbase.options.TransactionGetOptions`): Optional parameters for this operation.
            **kwargs (Dict[str, Any]): keyword arguments that can be used in place or to
                override provided :class:`~couchbase.options.TransactionGetOptions`

        Returns:
            :class:`couchbase.transactions.TransactionGetResult`: Document in collection, in a form useful for passing
                to other transaction operations. Or `None` if the document was not found.
        Raises:
            :class:`couchbase.exceptions.TransactionOperationFailed`: If the operation failed.  In practice, there is
                no need to handle the exception, as the transaction will rollback regardless.
        """
        if 'transcoder' not in kwargs and isinstance(options, TransactionGetOptions):
            kwargs['transcoder'] = options.get('transcoder', None)
        return self._get(coll, key, **kwargs)

    @BlockingWrapper.block(TransactionGetResult)
    def _get_replica_from_preferred_server_group(self,
                                                 coll,     # type: Collection
                                                 key,      # type: str
                                                 **kwargs  # type: Dict[str, Any]
                                                 ) -> TransactionGetResult:
        return super().get_replica_from_preferred_server_group(coll, key, **kwargs)

    def get_replica_from_preferred_server_group(self,
                                                coll,          # type: Collection
                                                key,           # type: str
                                                options=None,  # type: Optional[TransactionGetReplicaFromPreferredServerGroupOptions]  # noqa: E501
                                                **kwargs       # type: Dict[str, Any]
                                                ) -> TransactionGetResult:
        """
        Get a document within this transaction from any replica in the preferred server group that has been specified in
            the :class:`couchbase.options.ClusterOptions`.

        Args:
            coll (:class:`couchbase.collection.Collection`): Collection to use to find the document.
            key (str): document key.
            options (:class:`~couchbase.options.TransactionGetReplicaFromPreferredServerGroupOptions`): Optional
                parameters for this operation.
            **kwargs (Dict[str, Any]): keyword arguments that can be used in place or to
                override provided :class:`~couchbase.options.TransactionGetReplicaFromPreferredServerGroupOptions`

        Returns:
            :class:`couchbase.transactions.TransactionGetResult`: Document in collection, in a form useful for passing
                to other transaction operations. Or `None` if the document was not found.
        Raises:
            :class:`couchbase.exceptions.TransactionOperationFailed`: If the operation failed.  In practice, there is
                no need to handle the exception, as the transaction will rollback regardless.
            :class:`couchbase.exceptions.DocumentUnretrievableException`: If the document could not be retrieved from
                any replica in the preferred server group. The transaction will not rollback if this exception is
                caught.
        """
        if 'transcoder' not in kwargs and isinstance(options, TransactionGetReplicaFromPreferredServerGroupOptions):
            kwargs['transcoder'] = options.get('transcoder', None)
        return self._get_replica_from_preferred_server_group(coll, key, **kwargs)

    @BlockingWrapper.block(TransactionGetMultiResult)
    def _get_multi(self,
                   specs,    # type: Union[List[TransactionGetMultiSpec], Tuple[TransactionGetMultiSpec]]
                   **kwargs  # type: Dict[str, Any]
                   ) -> TransactionGetMultiResult:
        return super().get_multi(specs, **kwargs)

    def get_multi(self,
                  specs,         # type: Union[List[TransactionGetMultiSpec], Tuple[TransactionGetMultiSpec]]
                  options=None,  # type: Optional[TransactionGetMultiOptions]
                  **kwargs       # type: Dict[str, Any]
                  ) -> TransactionGetMultiResult:
        """
        Get multiple documents within this transaction.

        Args:
            specs (Union[List[:class:`~couchbase.transactions.TransactionGetMultiSpec`], Tuple[:class:`~couchbase.transactions.TransactionGetMultiSpec`]]):
                The required information for the documents involved for this operation.
            options (:class:`~couchbase.options.TransactionGetMultiOptions`, optional): Optional parameters for this operation.
            **kwargs (Dict[str, Any]): keyword arguments that can be used in place or to
                override provided :class:`~couchbase.options.TransactionGetMultiOptions`

        Returns:
            :class:`~couchbase.transactions.TransactionGetMultiResult`: Collection of results from the operation.

        Raises:
            :class:`~couchbase.exceptions.TransactionOperationFailed`: If the operation failed.  In practice, there is
                no need to handle the exception, as the transaction will rollback regardless.
        """  # noqa: E501
        if 'mode' not in kwargs and isinstance(options, TransactionGetMultiOptions):
            kwargs['mode'] = options.get('mode', None)
        return self._get_multi(specs, **kwargs)

    @BlockingWrapper.block(TransactionGetMultiReplicasFromPreferredServerGroupResult)
    def _get_multi_replicas_from_preferred_server_group(self,
                                                        specs,    # type: Union[List[TransactionGetMultiReplicasFromPreferredServerGroupSpec], Tuple[TransactionGetMultiReplicasFromPreferredServerGroupSpec]]  # noqa: E501
                                                        **kwargs  # type: Dict[str, Any]
                                                        ) -> TransactionGetMultiReplicasFromPreferredServerGroupResult:
        return super().get_multi_replicas_from_preferred_server_group(specs, **kwargs)

    def get_multi_replicas_from_preferred_server_group(self,
                                                       specs,         # type: Union[List[TransactionGetMultiReplicasFromPreferredServerGroupSpec], Tuple[TransactionGetMultiReplicasFromPreferredServerGroupSpec]] # noqa: E501
                                                       options=None,  # type: Optional[TransactionGetMultiReplicasFromPreferredServerGroupOptions]  # noqa: E501
                                                       **kwargs       # type: Dict[str, Any]
                                                       ) -> TransactionGetMultiReplicasFromPreferredServerGroupResult:
        """
        Get multiple documents within this transaction from any replica.

        Args:
            specs (Union[List[:class:`~couchbase.transactions.TransactionGetMultiReplicasFromPreferredServerGroupSpec`], Tuple[:class:`~couchbase.transactions.TransactionGetMultiReplicasFromPreferredServerGroupSpec`]]):
                The required information for the documents involved for this operation.
            options (:class:`~couchbase.options.TransactionGetMultiReplicasFromPreferredServerGroupOptions`, optional): Optional parameters for this operation.
            **kwargs (Dict[str, Any]): keyword arguments that can be used in place or to
                override provided :class:`~couchbase.options.TransactionGetMultiReplicasFromPreferredServerGroupOptions`

        Returns:
            :class:`~couchbase.transactions.TransactionGetMultiReplicasFromPreferredServerGroupResult`: Collection of results from the operation.
        Raises:
            :class:`~couchbase.exceptions.TransactionOperationFailed`: If the operation failed.  In practice, there is
                no need to handle the exception, as the transaction will rollback regardless.
        """  # noqa: E501
        if 'mode' not in kwargs and isinstance(options, TransactionGetMultiReplicasFromPreferredServerGroupOptions):
            kwargs['mode'] = options.get('mode', None)
        return self._get_multi_replicas_from_preferred_server_group(specs, **kwargs)

    @BlockingWrapper.block(TransactionGetResult)
    def _insert(self,
                coll,     # type: Collection
                key,      # type: str
                value,    # type: JSONType
                **kwargs  # type: Dict[str, Any]
                ) -> Optional[TransactionGetResult]:
        return super().insert(coll, key, value, **kwargs)

    def insert(self,
               coll,          # type: Collection
               key,           # type: str
               value,         # type: JSONType
               options=None,  # type: Optional[TransactionInsertOptions]
               **kwargs       # type: Dict[str, Any]
               ) -> Optional[TransactionGetResult]:
        """
        Insert a new document within a transaction.

        Args:
            coll (:class:`couchbase.collection.Collection`): Collection to use to find the document.
            key (str): document key.
            value (:class:`couchbase._utils.JSONType):  Contents of the document.
            options (:class:`~couchbase.options.TransactionInsertOptions`): Optional parameters for this operation.
            **kwargs (Dict[str, Any]): keyword arguments that can be used in place or to
                override provided :class:`~couchbase.options.TransactionInsertOptions`

        Returns:
           :class:`couchbase.transactions.TransactionGetResult`: Document in collection, in a form useful for passing
                to other transaction operations.
        Raises:
            :class:`couchbase.exceptions.TransactionOperationFailed`: If the operation failed.  In practice, there is
                no need to handle the exception, as the transaction will rollback regardless.
        """
        if 'transcoder' not in kwargs and isinstance(options, TransactionInsertOptions):
            kwargs['transcoder'] = options.get('transcoder', None)
        return self._insert(coll, key, value, **kwargs)

    @BlockingWrapper.block(TransactionGetResult)
    def _replace(self,
                 txn_get_result,  # type: TransactionGetResult
                 value,           # type: JSONType
                 **kwargs,        # type: Dict[str, Any]
                 ) -> TransactionGetResult:
        return super().replace(txn_get_result, value, **kwargs)

    def replace(self,
                txn_get_result,  # type: TransactionGetResult
                value,           # type: JSONType
                options=None,    # type: Optional[TransactionReplaceOptions]
                **kwargs,        # type: Dict[str, Any]
                ) -> TransactionGetResult:
        """
        Replace the contents of a document within a transaction.

        Args:
            txn_get_result (:class:`couchbase.transactions.TransactionGetResult`): Document to replace, gotten from a
              previous call to another transaction operation.
            value (:class:`couchbase._utils.JSONType):  The new contents of the document.
            options (:class:`~couchbase.options.TransactionReplaceOptions`): Optional parameters for this operation.
            **kwargs (Dict[str, Any]): keyword arguments that can be used in place or to
                override provided :class:`~couchbase.options.TransactionReplaceOptions`

        Returns:
           :class:`couchbase.transactions.TransactionGetResult`: Document in collection, in a form useful for passing
                to other transaction operations.
        Raises:
            :class:`couchbase.exceptions.TransactionOperationFailed`: If the operation failed.  In practice, there is
                no need to handle the exception, as the transaction will rollback regardless.

        """  # noqa: E501
        if 'transcoder' not in kwargs and isinstance(options, TransactionReplaceOptions):
            kwargs['transcoder'] = options.get('transcoder', None)
        return self._replace(txn_get_result, value, **kwargs)

    @BlockingWrapper.block(None)
    def remove(self,
               txn_get_result,  # type: TransactionGetResult
               **kwargs         # type: Dict[str, Any]
               ) -> None:
        """
        Remove a document in a transaction.

        Args:
            txn_get_result (:class:`couchbase.transactions.TransactionGetResult`): Document to delete.
            **kwargs (Dict[str, Any]): currently unused.
        Returns:
            None
        Raises:
            :class:`couchbase.exceptions.TransactionOperationFailed`: If the operation failed.  In practice, there is
                no need to handle the exception, as the transaction will rollback regardless.
        """
        return super().remove(txn_get_result, **kwargs)

    @BlockingWrapper.block(TransactionQueryResults)
    def query(self,
              query,           # type: str
              options=None,    # type: Optional[TransactionQueryOptions]
              **kwargs         # type: Dict[str, Any]
              ) -> TransactionQueryResults:
        """
        Perform a query within a transaction.

        Args:
            query (str): Query to perform.
            options (:class:`couchbase.transactions.TransactionQueryOptions`): Query options to use, if any.
            **kwargs (Dict[str, Any]): currently unused.

        Returns:
            :class:`couchbase.transactions.TransactionQueryResult`
        Raises:
            :class:`couchbase.exceptions.TransactionOperationFailed`: If the operation failed.  In practice, there is
                no need to handle the exception, as the transaction will rollback regardless.
            :class:`couchbase.exceptions.CouchbaseException`: If the operation failed, but the transaction will not
                necessarily be rolled back, a CouchbaseException other than TransactionOperationFailed will be raised.
                If handled, the transaction will not rollback.
        """
        if options is None:
            options = TransactionQueryOptions()
        return super().query(query, options, **kwargs)
