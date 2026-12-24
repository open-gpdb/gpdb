//---------------------------------------------------------------------------
//	Greenplum Database
//	Copyright (C) 2014 Pivotal, Inc.
//
//	@filename:
//		CConstExprEvaluatorDXLTest.cpp
//
//	@doc:
//		Unit tests for CConstExprEvaluatorDXL
//
//	@owner:
//
//
//	@test:
//
//---------------------------------------------------------------------------

#include "unittest/gpopt/eval/CConstExprEvaluatorDXLTest.h"

#include "gpos/common/CAutoRef.h"

#include "gpopt/base/CAutoOptCtxt.h"
#include "gpopt/base/CUtils.h"
#include "gpopt/eval/CConstExprEvaluatorDXL.h"
#include "gpopt/exception.h"
#include "gpopt/mdcache/CMDAccessor.h"
#include "gpopt/operators/CExpression.h"
#include "gpopt/operators/CPredicateUtils.h"
#include "gpopt/operators/CScalarConst.h"
#include "gpopt/operators/CScalarFunc.h"
#include "naucrates/base/IDatumInt4.h"
#include "naucrates/dxl/operators/CDXLDatumInt4.h"
#include "naucrates/dxl/operators/CDXLNode.h"
#include "naucrates/dxl/operators/CDXLScalarConstValue.h"

#include "unittest/base.h"
#include "unittest/gpopt/CTestUtils.h"

using namespace gpdxl;
using namespace gpnaucrates;
using namespace gpopt;

// Value  which the dummy constant evaluator should produce.
const INT CConstExprEvaluatorDXLTest::m_iDefaultEvalValue = 300;

//---------------------------------------------------------------------------
//	@function:
//		CConstExprEvaluatorDXLTest::CDummyConstDXLNodeEvaluator::EvaluateExpr
//
//	@doc:
//		Evaluate the given DXL node representing an expression and returns a dummy
//		value as DXL. Caller must release it.
//
//---------------------------------------------------------------------------
gpdxl::CDXLNode *
CConstExprEvaluatorDXLTest::CDummyConstDXLNodeEvaluator::EvaluateExpr(
	const gpdxl::CDXLNode * /*pdxlnExpr*/
)
{
	const IMDTypeInt4 *pmdtypeint4 = m_pmda->PtMDType<IMDTypeInt4>();
	pmdtypeint4->MDId()->AddRef();

	CDXLDatumInt4 *dxl_datum = GPOS_NEW(m_mp) CDXLDatumInt4(
		m_mp, pmdtypeint4->MDId(), false /*is_const_null*/, m_val);
	CDXLScalarConstValue *pdxlnConst =
		GPOS_NEW(m_mp) CDXLScalarConstValue(m_mp, dxl_datum);

	return GPOS_NEW(m_mp) CDXLNode(m_mp, pdxlnConst);
}

//---------------------------------------------------------------------------
//	@function:
//		CConstExprEvaluatorDXLTest::EresUnittest
//
//	@doc:
//		Executes all unit tests for CConstExprEvaluatorDXL
//
//---------------------------------------------------------------------------
GPOS_RESULT
CConstExprEvaluatorDXLTest::EresUnittest()
{
	{
		CUnittest rgut[] = {
			GPOS_UNITTEST_FUNC_THROW(
				CConstExprEvaluatorDXLTest::EresUnittest_NonScalar,
				gpdxl::ExmaGPOPT, gpdxl::ExmiEvalUnsupportedScalarExpr),
			GPOS_UNITTEST_FUNC_THROW(
				CConstExprEvaluatorDXLTest::EresUnittest_NestedSubquery,
				gpdxl::ExmaGPOPT, gpdxl::ExmiEvalUnsupportedScalarExpr),
			GPOS_UNITTEST_FUNC_THROW(CConstExprEvaluatorDXLTest::
										 EresUnittest_ScalarContainingVariables,
									 gpdxl::ExmaGPOPT,
									 gpdxl::ExmiEvalUnsupportedScalarExpr),
			GPOS_UNITTEST_FUNC(
				CConstExprEvaluatorDXLTest::EresUnittest_ConstantComparison),
			GPOS_UNITTEST_FUNC(
				CConstExprEvaluatorDXLTest::EresUnittest_ComparisonWithImmutableCast),
			GPOS_UNITTEST_FUNC(
				CConstExprEvaluatorDXLTest::EresUnittest_ImmutableConstant),
			GPOS_UNITTEST_FUNC_THROW(
				CConstExprEvaluatorDXLTest::EresUnittest_StableFunction,
				gpdxl::ExmaGPOPT, gpdxl::ExmiEvalUnsupportedScalarExpr),
			GPOS_UNITTEST_FUNC_THROW(
				CConstExprEvaluatorDXLTest::EresUnittest_VolatileFunction,
				gpdxl::ExmaGPOPT, gpdxl::ExmiEvalUnsupportedScalarExpr),
		};

		return CUnittest::EresExecute(rgut, GPOS_ARRAY_SIZE(rgut));
	}
}

//---------------------------------------------------------------------------
//	@function:
//		CConstExprEvaluatorDXLTest::EresUnittest_NonScalar
//
//	@doc:
//		Test that evaluation fails for a non scalar input.
//
//---------------------------------------------------------------------------
// SQL example: SELECT * FROM base_table;
// The evaluator receives the table scan, a relational expression.
GPOS_RESULT
CConstExprEvaluatorDXLTest::EresUnittest_NonScalar()
{
	CTestUtils::CTestSetup testsetup;
	CMemoryPool *mp = testsetup.Pmp();
	CDummyConstDXLNodeEvaluator consteval(mp, testsetup.Pmda(),
										  m_iDefaultEvalValue);
	CConstExprEvaluatorDXL *pceeval =
		GPOS_NEW(mp) CConstExprEvaluatorDXL(mp, testsetup.Pmda(), &consteval);

	CExpression *pexprGet = CTestUtils::PexprLogicalGet(testsetup.Pmp());

	// this call should raise an exception
	CExpression *pexprResult = pceeval->PexprEval(pexprGet);
	CRefCount::SafeRelease(pexprResult);
	pexprGet->Release();
	pceeval->Release();

	return GPOS_OK;
}

//---------------------------------------------------------------------------
//	@function:
//		CConstExprEvaluatorDXLTest::EresUnittest_NestedSubquery
//
//	@doc:
//		Test that an error is raised for a scalar with a nested subquery.
//
//---------------------------------------------------------------------------
// SQL example: SELECT c = ANY (VALUES (0), (1), (2)) FROM rel1;
// The evaluator receives the ANY expression with its subquery.
GPOS_RESULT
CConstExprEvaluatorDXLTest::EresUnittest_NestedSubquery()
{
	CTestUtils::CTestSetup testsetup;
	CMemoryPool *mp = testsetup.Pmp();
	CDummyConstDXLNodeEvaluator consteval(mp, testsetup.Pmda(),
										  m_iDefaultEvalValue);
	CConstExprEvaluatorDXL *pceeval =
		GPOS_NEW(mp) CConstExprEvaluatorDXL(mp, testsetup.Pmda(), &consteval);

	CExpression *pexprSelect =
		CTestUtils::PexprLogicalSelectWithConstAnySubquery(testsetup.Pmp());
	CExpression *pexprPredicate = (*pexprSelect)[1];
	GPOS_ASSERT(COperator::EopScalarSubqueryAny ==
				pexprPredicate->Pop()->Eopid());

	// this call should raise an exception
	CExpression *pexprResult = pceeval->PexprEval(pexprPredicate);
	CRefCount::SafeRelease(pexprResult);
	pexprSelect->Release();
	pceeval->Release();

	return GPOS_OK;
}

//---------------------------------------------------------------------------
//	@function:
//		CConstExprEvaluatorDXLTest::EresUnittest_ScalarContainingVariables
//
//	@doc:
//		Test that an error is raised for a scalar containing variables.
//
//---------------------------------------------------------------------------
// SQL example: SELECT 200 = t.c FROM t;
// The evaluator receives the comparison with the column reference.
GPOS_RESULT
CConstExprEvaluatorDXLTest::EresUnittest_ScalarContainingVariables()
{
	CTestUtils::CTestSetup testsetup;
	CMemoryPool *mp = testsetup.Pmp();
	CDummyConstDXLNodeEvaluator consteval(mp, testsetup.Pmda(),
										  m_iDefaultEvalValue);
	CConstExprEvaluatorDXL *pceeval =
		GPOS_NEW(mp) CConstExprEvaluatorDXL(mp, testsetup.Pmda(), &consteval);

	const IMDTypeInt4 *pmdtypeint4 = testsetup.Pmda()->PtMDType<IMDTypeInt4>();
	CColumnFactory *col_factory = COptCtxt::PoctxtFromTLS()->Pcf();
	CColRef *pcrComputed =
		col_factory->PcrCreate(pmdtypeint4, default_type_modifier);

	// create a comparison, where one of the children is a variable
	CExpression *pexprFunCall = CUtils::PexprScalarEqCmp(
		testsetup.Pmp(),
		CUtils::PexprScalarConstInt4(testsetup.Pmp(), 200 /*val*/),
		CUtils::PexprScalarIdent(testsetup.Pmp(), pcrComputed));

	// this call should raise an exception
	CExpression *pexprResult = pceeval->PexprEval(pexprFunCall);
	CRefCount::SafeRelease(pexprResult);
	pexprFunCall->Release();
	pceeval->Release();

	return GPOS_OK;
}

void
CConstExprEvaluatorDXLTest::AssertEvaluatesToDefault(CMemoryPool *mp,
													CMDAccessor *md_accessor,
													CExpression *expr)
{
	CDummyConstDXLNodeEvaluator consteval(mp, md_accessor, m_iDefaultEvalValue);
	CAutoRef<CConstExprEvaluatorDXL> evaluator(
		GPOS_NEW(mp) CConstExprEvaluatorDXL(mp, md_accessor, &consteval));
	CAutoRef<CExpression> result(evaluator->PexprEval(expr));
	GPOS_RTL_ASSERT(CUtils::FScalarConst(result.Value()));
	const IDatumInt4 *datum = dynamic_cast<const IDatumInt4 *>(
		CScalarConst::PopConvert(result->Pop())->GetDatum());
	GPOS_RTL_ASSERT(NULL != datum && !datum->IsNull() &&
					datum->Value() == m_iDefaultEvalValue);
}

// SQL example: SELECT 42::integer = 42::integer;
// The test checks that the original comparison check accepts it.
GPOS_RESULT
CConstExprEvaluatorDXLTest::EresUnittest_ConstantComparison()
{
	CTestUtils::CTestSetup testsetup;
	CMemoryPool *mp = testsetup.Pmp();
	CAutoRef<CExpression> comparison(CUtils::PexprScalarEqCmp(
		mp, CUtils::PexprScalarConstInt4(mp, 42),
		CUtils::PexprScalarConstInt4(mp, 42)));
	GPOS_RTL_ASSERT(
		CPredicateUtils::FCompareConstToConstIgnoreCast(comparison.Value()));
	AssertEvaluatesToDefault(mp, testsetup.Pmda(), comparison.Value());
	return GPOS_OK;
}

// SQL example: SELECT CAST(42::integer AS bigint) = 42::bigint;
// The test constructs the cast node directly to avoid SQL constant folding.
GPOS_RESULT
CConstExprEvaluatorDXLTest::EresUnittest_ComparisonWithImmutableCast()
{
	CTestUtils::CTestSetup testsetup;
	CMemoryPool *mp = testsetup.Pmp();
	CMDAccessor *md_accessor = testsetup.Pmda();

	// The int4-to-int8 cast uses a function and is not binary-coercible.
	CExpression *cast_expr = CUtils::PexprCast(
		mp, md_accessor, CUtils::PexprScalarConstInt4(mp, 42),
		md_accessor->PtMDType<IMDTypeInt8>()->MDId());
	CAutoRef<CExpression> comparison(CUtils::PexprScalarEqCmp(
		mp, cast_expr, CUtils::PexprScalarConstInt8(mp, 42)));
	GPOS_RTL_ASSERT(
		!CPredicateUtils::FCompareConstToConstIgnoreCast(comparison.Value()));

	AssertEvaluatesToDefault(mp, md_accessor, comparison.Value());
	return GPOS_OK;
}

// SQL example: SELECT 42::integer;
// The evaluator receives the standalone constant.
GPOS_RESULT
CConstExprEvaluatorDXLTest::EresUnittest_ImmutableConstant()
{
	CTestUtils::CTestSetup testsetup;
	CMemoryPool *mp = testsetup.Pmp();
	CAutoRef<CExpression> constant(CUtils::PexprScalarConstInt4(mp, 42));
	AssertEvaluatesToDefault(mp, testsetup.Pmda(), constant.Value());
	return GPOS_OK;
}

GPOS_RESULT
CConstExprEvaluatorDXLTest::EvaluateColumnFreeFunction(OID func_oid)
{
	CTestUtils::CTestSetup testsetup;
	CMemoryPool *mp = testsetup.Pmp();
	CMDAccessor *md_accessor = testsetup.Pmda();
	CDummyConstDXLNodeEvaluator consteval(mp, md_accessor, m_iDefaultEvalValue);
	CAutoRef<CConstExprEvaluatorDXL> evaluator(
		GPOS_NEW(mp) CConstExprEvaluatorDXL(mp, md_accessor, &consteval));

	CAutoRef<IMDId> func_id(
		GPOS_NEW(mp) CMDIdGPDB(IMDId::EmdidGeneral, func_oid));
	const IMDFunction *function = md_accessor->RetrieveFunc(func_id.Value());
	CWStringConst *name =
		GPOS_NEW(mp) CWStringConst(mp, function->Mdname().GetMDName()->GetBuffer());
	IMDId *return_type = function->GetResultTypeMdid();
	return_type->AddRef();
	CScalarFunc *scalar_func = GPOS_NEW(mp) CScalarFunc(
		mp, func_id.Reset(), return_type, default_type_modifier, name,
		false /*funcvariadic*/);
	CAutoRef<CExpression> expr(GPOS_NEW(mp) CExpression(mp, scalar_func));

	CAutoRef<CExpression> result(evaluator->PexprEval(expr.Value()));
	return GPOS_OK;
}

// SQL example: SELECT pg_backend_pid();
// The evaluator must reject the STABLE function.
GPOS_RESULT
CConstExprEvaluatorDXLTest::EresUnittest_StableFunction()
{
	return EvaluateColumnFreeFunction(2026 /*pg_backend_pid*/);
}

// SQL example: SELECT random();
// The evaluator must reject the VOLATILE function.
GPOS_RESULT
CConstExprEvaluatorDXLTest::EresUnittest_VolatileFunction()
{
	return EvaluateColumnFreeFunction(1598 /*random*/);
}

// EOF
